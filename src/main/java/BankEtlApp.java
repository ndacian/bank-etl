import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.functions;
import org.apache.spark.sql.SaveMode;

import java.util.Properties;

public class BankEtlApp {

    public static void main(String[] args) {
        SparkSession spark = SparkSession
                .builder()
                .appName("BankDataETL")
                .master("local[*]") 
                .getOrCreate();

        spark.sparkContext().setLogLevel("ERROR");

        System.out.println(">>> Iniciando bank-etl...");

        Dataset<Row> rawData = spark.read()
                .option("header", "true")
                .option("delimiter", ",")
                .option("inferSchema", "true")
                .csv("src/main/resources/bank.csv");
        
        rawData.printSchema();
        rawData.createOrReplaceTempView("bank_data");
        loadToPostgres(rawData);

        solveBusinessQuestions(spark, rawData);

        spark.stop();
    }

    private static void loadToPostgres(Dataset<Row> df) {
        System.out.println(">>> Cargando datos en PostgreSQL...");
        String url = "jdbc:postgresql://localhost:5432/bank_data";
        Properties props = new Properties();
        props.setProperty("user", "admin");
        props.setProperty("password", "password");
        props.setProperty("driver", "org.postgresql.Driver");

        try {
            df.write()
              .mode(SaveMode.Overwrite)
              .jdbc(url, "public.campaign_data", props);
            System.out.println(">>> Datos persistidos en tabla 'campaign_data'.");
        } catch (Exception e) {
            System.err.println("Aviso: No se pudo conectar a Postgres");
        }
    }

    private static void solveBusinessQuestions(SparkSession spark, Dataset<Row> df) {
        System.out.println("\n--- RESULTADOS DEL ANÁLISIS ---");

        Dataset<Row> dfWithRanges = df.withColumn("age_range", 
            functions.expr("CASE " +
                "WHEN age < 20 THEN '0-19' " +
                "WHEN age BETWEEN 20 AND 29 THEN '20-29' " +
                "WHEN age BETWEEN 30 AND 39 THEN '30-39' " +
                "WHEN age BETWEEN 40 AND 49 THEN '40-49' " +
                "WHEN age BETWEEN 50 AND 59 THEN '50-59' " +
                "ELSE '60+' END"));
        
        dfWithRanges.createOrReplaceTempView("bank_enhanced");

        System.out.println("\n1. Rango de edad que contrata más préstamos (loan='yes'):");
        spark.sql(
            "SELECT age_range, count(*) as total_loans " +
            "FROM bank_enhanced " +
            "WHERE loan = 'yes' " +
            "GROUP BY age_range " +
            "ORDER BY total_loans DESC " +
            "LIMIT 1"
        ).show();

        System.out.println("2. Rango de edad y marital state con más dinero (Suma Balance):");
        spark.sql(
            "SELECT age_range, marital, sum(balance) as total_money " +
            "FROM bank_enhanced " +
            "GROUP BY age_range, marital " +
            "ORDER BY total_money DESC " +
            "LIMIT 1"
        ).show();

        System.out.println("3. Forma de contacto más común (25-35 años):");
        spark.sql(
            "SELECT contact, count(*) as frequency " +
            "FROM bank_data " +
            "WHERE age BETWEEN 25 AND 35 " +
            "GROUP BY contact " +
            "ORDER BY frequency DESC " +
            "LIMIT 1"
        ).show();

        System.out.println("4. Estadísticas de balance por campaing, marital status y profession=job:");
        spark.sql(
            "SELECT campaign, marital, job, " +
            "ROUND(avg(balance), 2) as avg_balance, " +
            "max(balance) as max_balance, " +
            "min(balance) as min_balance " +
            "FROM bank_data " +
            "GROUP BY campaign, marital, job " +
            "ORDER BY campaign, marital, job"
        ).show(10, false);

        System.out.println("5. Trabajo más común (married, housing=yes, balance>1200, campaing 3):");
        spark.sql(
            "SELECT job, count(*) as count " +
            "FROM bank_data " +
            "WHERE marital = 'married' " + // En el enunciado se dice que job=married pero entiendo que es un error ya que son dos columnas distintas
            "AND housing = 'yes' " +
            "AND balance > 1200 " +
            "AND campaign = 3 " +
            "GROUP BY job " +
            "ORDER BY count DESC " +
            "LIMIT 1"
        ).show();
    }
}