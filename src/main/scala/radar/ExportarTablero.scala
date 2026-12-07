package radar

import java.io.File
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Paths}
import java.time.LocalDate
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._

/** Publica los indicadores de oro para el tablero: archivos JSON pequeños en docs/indicadores/.
  * Solo datos agregados por entidad o por mes: ningún documento ni nombre de persona natural.
  */
object ExportarTablero {
  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder()
      .appName("exportar-tablero")
      .master("local[*]")
      .getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    val destino = Paths.get("docs/indicadores")
    Files.createDirectories(destino)

    // Una tabla pequeña → un archivo JSON con una lista. collect() trae todo al driver:
    // se puede porque son decenas de filas; con la tabla de contratos nunca.
    def guardar(df: DataFrame, nombre: String): Unit = {
      val filas = df.toJSON.collect()
      Files.write(destino.resolve(nombre), filas.mkString("[\n", ",\n", "\n]\n").getBytes(StandardCharsets.UTF_8))
      println(s"== $nombre: ${filas.length} filas")
    }

    guardar(spark.read.parquet("datos/oro/directa_por_mes").orderBy("mes"), "directa_por_mes.json")
    guardar(spark.read.parquet("datos/oro/directa_por_entidad")
      .select("nit_entidad", "entidad", "contratos", "pct_directa")
      .orderBy(desc("pct_directa")), "directa_por_entidad.json")
    guardar(spark.read.parquet("datos/oro/concentracion")
      .select("nit_entidad", "entidad", "contratos", "contratistas", "hhi", "nivel",
              "pct_mayor", "contratos_mayor", "mayor_es_entidad", "mayor_contratista")
      .orderBy(desc("hhi")), "concentracion.json")

    // De qué foto salen los datos (una carga a medias, «__en_curso», no cuenta)
    val foto = new File("datos/bronce/secop").list()
      .filter(n => n.startsWith("carga=") && !n.endsWith("__en_curso"))
      .max.stripPrefix("carga=")
    val contratos = spark.read.parquet("datos/plata/contratos").count()
    val meta =
      s"""{"foto": "$foto", "contratos": $contratos, "generado": "${LocalDate.now}",
         | "fuente": "SECOP II – Contratos Electrónicos, Colombia Compra Eficiente, datos.gov.co",
         | "licencia": "CC BY-SA 4.0"}
         |""".stripMargin
    Files.write(destino.resolve("meta.json"), meta.getBytes(StandardCharsets.UTF_8))
    println(s"== meta.json: foto $foto, $contratos contratos")

    spark.stop()
  }
}
