import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
object ProcessamentoCredito {
  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("Processamento_Scala_SQL_EMR")
      .getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    try {
      // 1. Leitura do S3
      val dfBruto = spark.read
        .option("header", "true")
        .option("inferSchema", "true")
        .csv("s3:/upscaleitfs/raw/dados_origem.csv")
      // 2. Registro da View (Dispensa o uso de CTEs no SQL)
      dfBruto.createOrReplaceTempView("v_propostas")
      // 3. Transformação via Spark SQL
      // Note que usamos SQL ANSI padrão, o que facilita a migração de lógica de DBAs
      val dfFinal = spark.sql("""
        SELECT
            categoria,
            SUM(valor_proposta) AS total_volume,
            COUNT(*) AS qtd_propostas,
            CURRENT_TIMESTAMP() AS data_processamento
        FROM v_propostas
        WHERE valor_proposta > 0
        GROUP BY categoria
      """)
      /* 4. Escrita em Parquet (Formato colunar de alta performance)
      dfFinal.write
        .mode("overwrite")
        .parquet("s3://upscaleitfs/analytics/resultado_processamento/")
      */
     // 4. Escrita formatada para fácil conferência
      dfFinal.write
        .mode("overwrite")
        .option("header", "true") // Para você ver os nomes das colunas no arquivo
        .option("delimiter", ";") // Padrão que usamos muito no Brasil
        .csv("s3://upscaleitfsv/analytics/resultado_processamento/")
      println("--- Job finalizado com sucesso! ---")
    } catch {
      case e: Exception =>
        println(s"### Erro no Job: ${e.getMessage}")
        sys.exit(1)
    } finally {
      spark.stop()
    }
  }
}
