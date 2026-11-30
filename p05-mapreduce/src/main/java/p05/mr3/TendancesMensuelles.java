package p05.mr3;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;
import java.util.Locale;
import java.util.regex.Pattern;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.conf.Configured;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.io.Writable;
import org.apache.hadoop.mapreduce.Counters;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.TaskCounter;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.util.Tool;
import org.apache.hadoop.util.ToolRunner;

/**
 * P05 - MR3 : tendances mensuelles des avis et des notes par produit.
 *
 * Question : pour chaque produit et chaque mois, combien d'avis, quelle note moyenne,
 * et combien de notes basses (1-2), neutres (3) et hautes (4-5) ?
 *
 * Entree (silver notes) : review_key \t parent_asin \t AAAA-MM \t note
 * Sortie (gold)         : parent_asin \t mois \t nb_avis \t somme_notes \t moyenne \t nb_bas \t nb_neutre \t nb_haut
 *
 *   Mapper   : ((parent_asin, mois), StatsNotes(1, note, bas, neutre, haut))
 *   Combiner : additionne effectifs, sommes et classes (jamais de moyenne de moyennes)
 *   Shuffle  : reunit tous les avis d'un meme couple produit-mois
 *   Reducer  : additionne, puis moyenne = somme / effectif ; controles de coherence
 *
 * Un mois sans avis n'a pas de ligne : c'est une absence, pas une note nulle.
 *
 * Usage : yarn jar p05-mapreduce.jar p05.mr3.TendancesMensuelles <entree notes silver> <sortie gold>
 */
public class TendancesMensuelles extends Configured implements Tool {

    public enum Compteurs {
        AVIS_LUS,               // lignes valides lues par les Mappers
        LIGNES_MALFORMEES,      // pas 4 champs ou produit vide
        MOIS_INVALIDE,          // mois hors format AAAA-MM (01 a 12)
        NOTE_HORS_BORNES,       // note non numerique ou hors [1, 5]
        AVIS_AGREGES,           // somme des effectifs ecrits : doit egaler avis_retenus_notes du manifeste
        INCOHERENCE_CLASSES,    // bas + neutre + haut != effectif
        MOYENNE_HORS_BORNES     // moyenne hors [1, 5]
    }

    static final Pattern MOIS = Pattern.compile("\\d{4}-(0[1-9]|1[0-2])");

    // ------------------------------------------------------- VALEUR COMPOSITE
    /** Valeur transportee du Mapper au Reducer : effectif, somme des notes, 3 classes. */
    public static class StatsNotes implements Writable {
        long nb;
        double somme;
        long bas;
        long neutre;
        long haut;

        public StatsNotes() { }

        void ajouter(StatsNotes o) {
            nb += o.nb;
            somme += o.somme;
            bas += o.bas;
            neutre += o.neutre;
            haut += o.haut;
        }

        void raz() {
            nb = 0; somme = 0; bas = 0; neutre = 0; haut = 0;
        }

        @Override
        public void write(DataOutput out) throws IOException {
            out.writeLong(nb);
            out.writeDouble(somme);
            out.writeLong(bas);
            out.writeLong(neutre);
            out.writeLong(haut);
        }

        @Override
        public void readFields(DataInput in) throws IOException {
            nb = in.readLong();
            somme = in.readDouble();
            bas = in.readLong();
            neutre = in.readLong();
            haut = in.readLong();
        }
    }

    // ------------------------------------------------------------------ MAPPER
    public static class NoteMapper extends Mapper<LongWritable, Text, Text, StatsNotes> {
        private final Text cle = new Text();
        private final StatsNotes v = new StatsNotes();

        @Override
        protected void map(LongWritable offset, Text ligne, Context ctx)
                throws IOException, InterruptedException {
            String[] c = ligne.toString().split("\t", -1);
            if (c.length != 4 || c[1].trim().isEmpty()) {
                ctx.getCounter(Compteurs.LIGNES_MALFORMEES).increment(1);
                return;
            }
            String mois = c[2].trim();
            if (!MOIS.matcher(mois).matches()) {
                ctx.getCounter(Compteurs.MOIS_INVALIDE).increment(1);
                return;
            }
            double note;
            try {
                note = Double.parseDouble(c[3].trim());
            } catch (NumberFormatException e) {
                ctx.getCounter(Compteurs.NOTE_HORS_BORNES).increment(1);
                return;
            }
            if (Double.isNaN(note) || note < 1.0 || note > 5.0) {
                ctx.getCounter(Compteurs.NOTE_HORS_BORNES).increment(1);
                return;
            }
            ctx.getCounter(Compteurs.AVIS_LUS).increment(1);

            v.raz();
            v.nb = 1;
            v.somme = note;
            if (note <= 2.0) {
                v.bas = 1;          // notes 1-2
            } else if (note >= 4.0) {
                v.haut = 1;         // notes 4-5
            } else {
                v.neutre = 1;       // note 3
            }
            cle.set(c[1].trim() + "\t" + mois);
            ctx.write(cle, v);
        }
    }

    // ---------------------------------------------------------------- COMBINER
    /** Somme partielle locale : effectifs, sommes et classes s'additionnent sans perte. */
    public static class StatsCombiner extends Reducer<Text, StatsNotes, Text, StatsNotes> {
        private final StatsNotes total = new StatsNotes();

        @Override
        protected void reduce(Text cle, Iterable<StatsNotes> valeurs, Context ctx)
                throws IOException, InterruptedException {
            total.raz();
            for (StatsNotes s : valeurs) {
                total.ajouter(s);
            }
            ctx.write(cle, total);
        }
    }

    // ----------------------------------------------------------------- REDUCER
    public static class StatsReducer extends Reducer<Text, StatsNotes, Text, Text> {
        private final StatsNotes total = new StatsNotes();
        private final Text sortie = new Text();

        @Override
        protected void reduce(Text cle, Iterable<StatsNotes> valeurs, Context ctx)
                throws IOException, InterruptedException {
            total.raz();
            for (StatsNotes s : valeurs) {
                total.ajouter(s);
            }
            if (total.nb <= 0) {
                return;
            }
            if (total.bas + total.neutre + total.haut != total.nb) {
                ctx.getCounter(Compteurs.INCOHERENCE_CLASSES).increment(1);
            }
            double moyenne = total.somme / total.nb;   // moyenne calculee UNE seule fois, ici
            if (moyenne < 1.0 || moyenne > 5.0) {
                ctx.getCounter(Compteurs.MOYENNE_HORS_BORNES).increment(1);
            }
            ctx.getCounter(Compteurs.AVIS_AGREGES).increment(total.nb);
            sortie.set(total.nb + "\t"
                    + String.format(Locale.ROOT, "%.1f", total.somme) + "\t"
                    + String.format(Locale.ROOT, "%.4f", moyenne) + "\t"
                    + total.bas + "\t" + total.neutre + "\t" + total.haut);
            ctx.write(cle, sortie);
        }
    }

    // ------------------------------------------------------------------ DRIVER
    @Override
    public int run(String[] args) throws Exception {
        if (args.length != 2) {
            System.err.println("Usage : p05.mr3.TendancesMensuelles <entree notes silver> <sortie gold>");
            return 1;
        }
        Configuration conf = getConf();
        Path entree = new Path(args[0]);
        Path sortie = new Path(args[1]);
        FileSystem fs = sortie.getFileSystem(conf);
        if (!fs.exists(entree)) {
            System.err.println("ERREUR : l'entree " + entree + " n'existe pas.");
            return 2;
        }
        if (fs.exists(sortie)) {
            System.err.println("ERREUR : la sortie " + sortie + " existe deja (aucun ecrasement silencieux).");
            return 2;
        }

        Job job = Job.getInstance(conf, "P05-MR3 tendances mensuelles produit");
        job.setJarByClass(TendancesMensuelles.class);
        job.setMapperClass(NoteMapper.class);
        job.setCombinerClass(StatsCombiner.class);
        job.setReducerClass(StatsReducer.class);
        // Partitioner : HashPartitioner par defaut sur (produit, mois) ; les mois d'un
        // produit tres commente se repartissent sur plusieurs reducers.
        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(StatsNotes.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);
        FileInputFormat.addInputPath(job, entree);
        FileOutputFormat.setOutputPath(job, sortie);

        long debut = System.currentTimeMillis();
        boolean ok = job.waitForCompletion(true);
        long duree = System.currentTimeMillis() - debut;

        Counters c = job.getCounters();
        long incoherences = c.findCounter(Compteurs.INCOHERENCE_CLASSES).getValue();
        long horsBornes = c.findCounter(Compteurs.MOYENNE_HORS_BORNES).getValue();
        System.out.println();
        System.out.println("=== P05-MR3 : bilan ===");
        System.out.println("Statut                 : " + (ok ? "SUCCES" : "ECHEC"));
        System.out.println("Duree                  : " + duree / 1000.0 + " s");
        System.out.println("Avis lus               : " + c.findCounter(Compteurs.AVIS_LUS).getValue());
        System.out.println("Lignes malformees      : " + c.findCounter(Compteurs.LIGNES_MALFORMEES).getValue());
        System.out.println("Mois invalides         : " + c.findCounter(Compteurs.MOIS_INVALIDE).getValue());
        System.out.println("Notes hors bornes      : " + c.findCounter(Compteurs.NOTE_HORS_BORNES).getValue());
        System.out.println("Entrees Combiner       : " + c.findCounter(TaskCounter.COMBINE_INPUT_RECORDS).getValue());
        System.out.println("Sorties Combiner       : " + c.findCounter(TaskCounter.COMBINE_OUTPUT_RECORDS).getValue());
        System.out.println("Couples produit-mois   : " + c.findCounter(TaskCounter.REDUCE_OUTPUT_RECORDS).getValue());
        System.out.println("Avis agreges           : " + c.findCounter(Compteurs.AVIS_AGREGES).getValue());
        System.out.println("Incoherences classes   : " + incoherences);
        System.out.println("Moyennes hors [1,5]    : " + horsBornes);
        System.out.println("Sortie                 : " + sortie);
        if (ok && (incoherences > 0 || horsBornes > 0)) {
            System.out.println("ATTENTION : controles non respectes.");
            return 4;
        }
        return ok ? 0 : 3;
    }

    public static void main(String[] args) throws Exception {
        System.exit(ToolRunner.run(new Configuration(), new TendancesMensuelles(), args));
    }
}
