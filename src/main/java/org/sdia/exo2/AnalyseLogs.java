package org.sdia.exo2;


import org.apache.spark.SparkConf;
import org.apache.spark.api.java.JavaPairRDD;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.JavaSparkContext;
import scala.Tuple2;

import java.util.Arrays;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

public class AnalyseLogs {
    public static void main(String[] args) {

        // 1️⃣ Configuration Spark
        SparkConf conf = new SparkConf()
                .setAppName("AnalyseLogs")
                .setMaster("local[*]");

        JavaSparkContext sc = new JavaSparkContext(conf);

        // 2️⃣ Charger le fichier de logs
        JavaRDD<String> logs = sc.textFile("access.log");

        // 3️⃣ Expression régulière pour parser les logs
        String logPattern = "^(\\S+) - (\\S+) \\[(.+?)\\] \"(\\S+) (\\S+) (\\S+)\" (\\d{3}) (\\d+|-)";

        Pattern pattern = Pattern.compile(logPattern);

        // 4️⃣ Extraire les champs importants
        JavaRDD<LogEntry> logEntries = logs.map(line -> {
            Matcher matcher = pattern.matcher(line);
            if (matcher.find()) {
                String ip = matcher.group(1);
                String datetime = matcher.group(3);
                String method = matcher.group(4);
                String resource = matcher.group(5);
                int status = Integer.parseInt(matcher.group(7));
                int size = matcher.group(8).equals("-") ? 0 : Integer.parseInt(matcher.group(8));
                return new LogEntry(ip, datetime, method, resource, status, size);
            } else {
                return null; // ligne non conforme
            }
        }).filter(entry -> entry != null);

        // 5️⃣ Statistiques de base
        long totalRequests = logEntries.count();
        long totalErrors = logEntries.filter(entry -> entry.getStatus() >= 400).count();
        double errorPercentage = (totalErrors * 100.0) / totalRequests;

        System.out.println("Total requêtes: " + totalRequests);
        System.out.println("Total erreurs: " + totalErrors);
        System.out.println("Pourcentage erreurs: " + String.format("%.2f", errorPercentage) + "%");

        // 6️⃣ Top 5 des IP
        JavaPairRDD<String, Integer> ipCounts = logEntries
                .mapToPair(entry -> new Tuple2<>(entry.getIp(), 1))
                .reduceByKey(Integer::sum);

        List<Tuple2<Integer, String>> top5Ips = ipCounts
                .mapToPair(tuple -> new Tuple2<>(tuple._2, tuple._1))
                .sortByKey(false)
                .take(5);

        System.out.println("\nTop 5 IP:");
        for (Tuple2<Integer, String> t : top5Ips) {
            System.out.println(t._2 + " => " + t._1 + " requêtes");
        }

        // 7️⃣ Top 5 ressources
        JavaPairRDD<String, Integer> resourceCounts = logEntries
                .mapToPair(entry -> new Tuple2<>(entry.getResource(), 1))
                .reduceByKey(Integer::sum);

        List<Tuple2<Integer, String>> top5Resources = resourceCounts
                .mapToPair(tuple -> new Tuple2<>(tuple._2, tuple._1))
                .sortByKey(false)
                .take(5);

        System.out.println("\nTop 5 ressources:");
        for (Tuple2<Integer, String> t : top5Resources) {
            System.out.println(t._2 + " => " + t._1 + " requêtes");
        }

        // 8️⃣ Répartition par code HTTP
        JavaPairRDD<Integer, Integer> statusCounts = logEntries
                .mapToPair(entry -> new Tuple2<>(entry.getStatus(), 1))
                .reduceByKey(Integer::sum);

        System.out.println("\nRépartition des codes HTTP:");
        statusCounts.collect().forEach(tuple ->
                System.out.println("Code " + tuple._1 + " => " + tuple._2 + " requêtes")
        );

        sc.close();
    }
}

// 🔹 Classe pour stocker une ligne de log
class LogEntry {
    private String ip;
    private String datetime;
    private String method;
    private String resource;
    private int status;
    private int size;

    public LogEntry(String ip, String datetime, String method, String resource, int status, int size) {
        this.ip = ip;
        this.datetime = datetime;
        this.method = method;
        this.resource = resource;
        this.status = status;
        this.size = size;
    }

    public String getIp() { return ip; }
    public String getDatetime() { return datetime; }
    public String getMethod() { return method; }
    public String getResource() { return resource; }
    public int getStatus() { return status; }
    public int getSize() { return size; }
}

