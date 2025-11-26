package org.sdia.exo1;



import org.apache.spark.SparkConf;
import org.apache.spark.api.java.JavaPairRDD;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.JavaSparkContext;
import scala.Tuple2;

public class VentesVilleAnnee {
    public static void main(String[] args) {

        SparkConf conf = new SparkConf()
                .setAppName("VentesParVilleAnnee")
                .setMaster("local[*]");

        JavaSparkContext sc = new JavaSparkContext(conf);

        // Charger fichier texte
        JavaRDD<String> ventes = sc.textFile("ventes.txt");

        // Format : date ville produit prix
        JavaPairRDD<Tuple2<String, String>, Double> ventesParVilleAnnee = ventes
                .mapToPair(line -> {
                    String[] parts = line.split("\\s+");
                    String annee = parts[0];
                    String ville = parts[1];
                    double prix = Double.parseDouble(parts[3]);

                    return new Tuple2<>(new Tuple2<>(annee, ville), prix);
                })
                .reduceByKey(Double::sum);

        // Affichage résultat
        ventesParVilleAnnee.foreach(result ->
                System.out.println("(" + result._1._1 + ", " + result._1._2 + ") => " + result._2)
        );

        sc.close();
    }
}
