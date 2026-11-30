package p05.mr2;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.conf.Configured;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Counters;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.util.Tool;
import org.apache.hadoop.util.ToolRunner;

/**
 * P05 - MR2 : TF-IDF distribue, poids lexicaux des produits.
 *
 * Question : quels termes sont frequents pour un produit mais rares chez les autres ?
 *
 * Entree  (sortie de MR1)   : parent_asin \t terme \t tf_raw
 * Parametre independant     : N = nombre de produits ayant au moins un document textuel
 *                             valide (lu dans manifeste.json du lot silver), passe par -D p05.N=...
 * Sortie                    : parent_asin \t terme \t tf_raw \t df \t N \t tfidf
 *
 *   Mapper  : (terme, (parent_asin, tf_raw))
 *   Shuffle : regroupe toutes les frequences d'un meme terme, tous produits confondus
 *   Reducer : df = nombre de produits distincts du terme,
 *             tfidf = (1 + ln(tf_raw)) * ln((N + 1) / (df + 1))   (IDF lisse)
 *   Pas de Combiner : le Reducer a besoin de la liste complete des produits d'un terme
 *   pour calculer df avant d'emettre ; une agregation locale ne reduirait rien d'utile.
 *
 * Usage : yarn jar p05-mapreduce.jar p05.mr2.TfIdfProduit -D p05.N=4743 <sortie MR1> <sortie MR2>
 */
public class TfIdfProduit extends Configured implements Tool {

    public static final String PARAM_N = "p05.N";

    public enum Compteurs {
        LIGNES_LUES,
        LIGNES_MALFORMEES,        // pas 3 champs, ou tf_raw non entier positif
        TERMES_DISTINCTS,         // nombre de termes (groupes du Reducer)
        COUPLES_EMIS,             // lignes produit-terme ecrites
        DOUBLONS_PRODUIT_TERME,   // meme couple vu deux fois : sortie MR1 incoherente
        DF_HORS_BORNES,           // df > N : N incorrect
        TFIDF_NON_FINI            // NaN ou infini
    }

    // ------------------------------------------------------------------ MAPPER
    public static class TermeMapper extends Mapper<LongWritable, Text, Text, Text> {
        private final Text terme = new Text();
        private final Text valeur = new Text();

        @Override
        protected void map(LongWritable offset, Text ligne, Context ctx)
                throws IOException, InterruptedException {
            ctx.getCounter(Compteurs.LIGNES_LUES).increment(1);
            String[] c = ligne.toString().split("\t", -1);
            if (c.length != 3 || c[0].isEmpty() || c[1].isEmpty()) {
                ctx.getCounter(Compteurs.LIGNES_MALFORMEES).increment(1);
                return;
            }
            try {
                if (Integer.parseInt(c[2]) <= 0) {
                    throw new NumberFormatException();
                }
            } catch (NumberFormatException e) {
                ctx.getCounter(Compteurs.LIGNES_MALFORMEES).increment(1);
                return;
            }
            terme.set(c[1]);
            valeur.set(c[0] + "\t" + c[2]);   // parent_asin \t tf_raw
            ctx.write(terme, valeur);
        }
    }

    // ----------------------------------------------------------------- REDUCER
    public static class TfIdfReducer extends Reducer<Text, Text, Text, Text> {
        private long n;
        private final Text cle = new Text();
        private final Text sortie = new Text();

        @Override
        protected void setup(Context ctx) {
            n = ctx.getConfiguration().getLong(PARAM_N, -1);
            if (n <= 0) {
                throw new IllegalStateException("Parametre " + PARAM_N + " absent ou invalide");
            }
        }

        @Override
        protected void reduce(Text terme, Iterable<Text> valeurs, Context ctx)
                throws IOException, InterruptedException {
            // Hadoop reutilise l'objet Text : on copie chaque valeur en String.
            List<String[]> produits = new ArrayList<>();
            Set<String> vus = new HashSet<>();
            for (Text v : valeurs) {
                String[] p = v.toString().split("\t", -1);
                if (!vus.add(p[0])) {
                    ctx.getCounter(Compteurs.DOUBLONS_PRODUIT_TERME).increment(1);
                    continue;
                }
                produits.add(p);
            }
            ctx.getCounter(Compteurs.TERMES_DISTINCTS).increment(1);

            long df = produits.size();
            if (df > n) {
                ctx.getCounter(Compteurs.DF_HORS_BORNES).increment(1);
            }
            double idf = Math.log((n + 1.0) / (df + 1.0));

            // ordre stable des produits -> sortie reproductible d'un run a l'autre
            Collections.sort(produits, (a, b) -> a[0].compareTo(b[0]));

            for (String[] p : produits) {
                long tf = Long.parseLong(p[1]);
                double tfidf = (1.0 + Math.log(tf)) * idf;
                if (Double.isNaN(tfidf) || Double.isInfinite(tfidf)) {
                    ctx.getCounter(Compteurs.TFIDF_NON_FINI).increment(1);
                    continue;
                }
                cle.set(p[0] + "\t" + terme.toString());
                sortie.set(tf + "\t" + df + "\t" + n + "\t" + String.format(Locale.ROOT, "%.6f", tfidf));
                ctx.write(cle, sortie);
                ctx.getCounter(Compteurs.COUPLES_EMIS).increment(1);
            }
        }
    }

    // ------------------------------------------------------------------ DRIVER
    @Override
    public int run(String[] args) throws Exception {
        Configuration conf = getConf();
        if (args.length != 2) {
            System.err.println("Usage : p05.mr2.TfIdfProduit -D p05.N=<N du manifeste> <sortie MR1> <sortie MR2>");
            return 1;
        }
        long n = conf.getLong(PARAM_N, -1);
        if (n <= 0) {
            System.err.println("ERREUR : indique N avec -D p05.N=<valeur> (champ N_produits_avec_document_textuel du manifeste).");
            return 1;
        }
        Path entree = new Path(args[0]);
        Path sortie = new Path(args[1]);
        FileSystem fs = sortie.getFileSystem(conf);
        if (!fs.exists(entree)) {
            System.err.println("ERREUR : l'entree " + entree + " n'existe pas (MR1 doit avoir reussi avant MR2).");
            return 2;
        }
        if (fs.exists(sortie)) {
            System.err.println("ERREUR : la sortie " + sortie + " existe deja (aucun ecrasement silencieux).");
            return 2;
        }

        Job job = Job.getInstance(conf, "P05-MR2 TF-IDF produit (N=" + n + ")");
        job.setJarByClass(TfIdfProduit.class);
        job.setMapperClass(TermeMapper.class);
        job.setReducerClass(TfIdfReducer.class);
        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(Text.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);
        FileInputFormat.addInputPath(job, entree);
        FileOutputFormat.setOutputPath(job, sortie);

        long debut = System.currentTimeMillis();
        boolean ok = job.waitForCompletion(true);
        long duree = System.currentTimeMillis() - debut;

        Counters c = job.getCounters();
        long dfHors = c.findCounter(Compteurs.DF_HORS_BORNES).getValue();
        long nonFini = c.findCounter(Compteurs.TFIDF_NON_FINI).getValue();
        long doublons = c.findCounter(Compteurs.DOUBLONS_PRODUIT_TERME).getValue();
        System.out.println();
        System.out.println("=== P05-MR2 : bilan ===");
        System.out.println("Statut                 : " + (ok ? "SUCCES" : "ECHEC"));
        System.out.println("Duree                  : " + duree / 1000.0 + " s");
        System.out.println("N (manifeste)          : " + n);
        System.out.println("Lignes MR1 lues        : " + c.findCounter(Compteurs.LIGNES_LUES).getValue());
        System.out.println("Lignes malformees      : " + c.findCounter(Compteurs.LIGNES_MALFORMEES).getValue());
        System.out.println("Termes distincts       : " + c.findCounter(Compteurs.TERMES_DISTINCTS).getValue());
        System.out.println("Couples emis           : " + c.findCounter(Compteurs.COUPLES_EMIS).getValue());
        System.out.println("Doublons produit-terme : " + doublons);
        System.out.println("df > N (doit etre 0)   : " + dfHors);
        System.out.println("TF-IDF NaN/infini      : " + nonFini);
        System.out.println("Sortie                 : " + sortie);
        if (ok && (dfHors > 0 || nonFini > 0 || doublons > 0)) {
            System.out.println("ATTENTION : controles non respectes, verifier N et la sortie de MR1.");
            return 4;
        }
        return ok ? 0 : 3;
    }

    public static void main(String[] args) throws Exception {
        System.exit(ToolRunner.run(new Configuration(), new TfIdfProduit(), args));
    }
}
