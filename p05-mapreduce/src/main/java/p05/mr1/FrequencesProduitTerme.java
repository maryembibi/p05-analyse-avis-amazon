package p05.mr1;

import java.io.IOException;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.conf.Configured;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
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
 * P05 - MR1 : frequences lexicales distribuees par produit.
 *
 * Question : pour chaque produit (parent_asin), combien de fois apparait chaque terme
 * dans l'ensemble de ses avis nettoyes ?
 *
 * Entree  (silver, une ligne par avis) : review_key \t parent_asin \t terme1 terme2 ...
 * Sortie  (gold, une ligne par couple)  : parent_asin \t terme \t tf_raw
 *
 *   Mapper   : ((parent_asin, terme), 1) pour chaque occurrence
 *   Combiner : somme locale (addition associative et commutative -> autorise)
 *   Shuffle  : regroupe toutes les emissions d'un meme couple produit-terme
 *   Reducer  : somme finale = tf_raw
 *
 * Usage : yarn jar p05-mapreduce.jar p05.mr1.FrequencesProduitTerme <entree> <sortie>
 *         (options Hadoop possibles avant les chemins, ex. -D mapreduce.job.reduces=2)
 */
public class FrequencesProduitTerme extends Configured implements Tool {

    /** Compteurs metier, affiches a la fin du job : servent a la verification. */
    public enum Compteurs {
        AVIS_LUS,            // lignes valides lues
        LIGNES_MALFORMEES,   // lignes sans 3 champs ou sans produit
        TOKENS_EMIS,         // occurrences emises = doit egaler total_tokens du manifeste
        VALEURS_IMPOSSIBLES  // compteurs <= 0 ignores par le Reducer
    }

    /** Separateur de la cle composite : parent_asin \t terme (sortie TSV directe). */
    static final String SEP = "\t";

    // ------------------------------------------------------------------ MAPPER
    public static class TermeMapper extends Mapper<LongWritable, Text, Text, IntWritable> {
        private static final IntWritable UN = new IntWritable(1);
        private final Text cle = new Text();

        @Override
        protected void map(LongWritable offset, Text ligne, Context ctx)
                throws IOException, InterruptedException {
            String[] champs = ligne.toString().split("\t", -1);
            if (champs.length != 3 || champs[1].trim().isEmpty()) {
                ctx.getCounter(Compteurs.LIGNES_MALFORMEES).increment(1);
                return;
            }
            ctx.getCounter(Compteurs.AVIS_LUS).increment(1);

            String produit = champs[1].trim();
            long emis = 0;
            for (String terme : champs[2].split(" ")) {
                if (terme.isEmpty()) {
                    continue;
                }
                cle.set(produit + SEP + terme);
                ctx.write(cle, UN);
                emis++;
            }
            ctx.getCounter(Compteurs.TOKENS_EMIS).increment(emis);
        }
    }

    // --------------------------------------------------- COMBINER et REDUCER
    /**
     * Additionne les compteurs d'un couple (produit, terme).
     * Utilise comme Combiner (somme partielle sur chaque noeud, moins de donnees
     * envoyees au shuffle) ET comme Reducer (somme finale).
     */
    public static class SommeReducer extends Reducer<Text, IntWritable, Text, IntWritable> {
        private final IntWritable total = new IntWritable();

        @Override
        protected void reduce(Text cle, Iterable<IntWritable> valeurs, Context ctx)
                throws IOException, InterruptedException {
            int somme = 0;
            for (IntWritable v : valeurs) {
                if (v.get() <= 0) {
                    ctx.getCounter(Compteurs.VALEURS_IMPOSSIBLES).increment(1);
                    continue;
                }
                somme += v.get();
            }
            if (somme > 0) {
                total.set(somme);
                ctx.write(cle, total);
            }
        }
    }

    // ------------------------------------------------------------------ DRIVER
    @Override
    public int run(String[] args) throws Exception {
        if (args.length != 2) {
            System.err.println("Usage : p05.mr1.FrequencesProduitTerme <entree tokens silver> <sortie gold>");
            return 1;
        }
        Configuration conf = getConf();
        Path entree = new Path(args[0]);
        Path sortie = new Path(args[1]);

        FileSystem fs = sortie.getFileSystem(conf);
        if (fs.exists(sortie)) {
            System.err.println("ERREUR : la sortie " + sortie + " existe deja (aucun ecrasement silencieux).");
            return 2;
        }

        Job job = Job.getInstance(conf, "P05-MR1 frequences produit-terme");
        job.setJarByClass(FrequencesProduitTerme.class);

        job.setMapperClass(TermeMapper.class);
        job.setCombinerClass(SommeReducer.class);
        job.setReducerClass(SommeReducer.class);
        // Partitioner : HashPartitioner par defaut sur la cle (produit, terme).
        // Il repartit les couples d'un meme produit sur plusieurs reducers, ce qui
        // limite l'effet d'un produit tres commente (skew) : pas de Partitioner sur mesure.

        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(IntWritable.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(IntWritable.class);

        FileInputFormat.addInputPath(job, entree);
        FileOutputFormat.setOutputPath(job, sortie);

        long debut = System.currentTimeMillis();
        boolean ok = job.waitForCompletion(true);
        long duree = System.currentTimeMillis() - debut;

        Counters c = job.getCounters();
        System.out.println();
        System.out.println("=== P05-MR1 : bilan ===");
        System.out.println("Statut                 : " + (ok ? "SUCCES" : "ECHEC"));
        System.out.println("Duree                  : " + duree / 1000.0 + " s");
        System.out.println("Avis lus               : " + c.findCounter(Compteurs.AVIS_LUS).getValue());
        System.out.println("Lignes malformees      : " + c.findCounter(Compteurs.LIGNES_MALFORMEES).getValue());
        System.out.println("Tokens emis (Map)      : " + c.findCounter(Compteurs.TOKENS_EMIS).getValue());
        System.out.println("Entrees Combiner       : " + c.findCounter(TaskCounter.COMBINE_INPUT_RECORDS).getValue());
        System.out.println("Sorties Combiner       : " + c.findCounter(TaskCounter.COMBINE_OUTPUT_RECORDS).getValue());
        System.out.println("Couples produit-terme  : " + c.findCounter(TaskCounter.REDUCE_OUTPUT_RECORDS).getValue());
        System.out.println("Valeurs impossibles    : " + c.findCounter(Compteurs.VALEURS_IMPOSSIBLES).getValue());
        System.out.println("Sortie                 : " + sortie);
        return ok ? 0 : 3;
    }

    public static void main(String[] args) throws Exception {
        System.exit(ToolRunner.run(new Configuration(), new FrequencesProduitTerme(), args));
    }
}
