package radar

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

object Explorar {
  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder()
      .appName("explorar-secop")
      .master("local[*]")
      .getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    val archivo = "datos/bronce/secop_narino.csv"

    // 1) MAL: como si cada línea del archivo fuera una fila
    val mal = spark.read.option("header", "true").csv(archivo)
    println(s"== Línea por línea: ${mal.count()} filas")

    // 2) BIEN: un texto entre comillas puede tener saltos de línea adentro
    val bronce = spark.read
      .option("header", "true")
      .option("multiLine", "true")   // un campo puede ocupar varias líneas
      .option("escape", "\"")        // las comillas dentro del texto vienen dobles: ""
      .csv(archivo)
    println(s"== Con multiLine: ${bronce.count()} filas")

    // 3) Primera mirada: ¿cómo viene escrito el estado del contrato?
    bronce.groupBy("estado_contrato").count().orderBy(desc("count")).show(false)

    // 4) ¿A quién le contratan? (la cédula es una persona natural)
    bronce.groupBy("tipodocproveedor").count().orderBy(desc("count")).show(false)

    // 5) La duración viene con unidades mezcladas: "2 Dia(s)", "9 Mes(es)"
    bronce
      .withColumn("unidad", regexp_extract(col("duraci_n_del_contrato"), """\d+\s+(.*)""", 1))
      .groupBy("unidad").count().orderBy(desc("count")).show(false)

    // 6) El valor viene como texto: hay que volverlo número
    val valores = bronce.withColumn("valor", col("valor_del_contrato").cast("double"))
    valores.select(
      count(when(col("valor") === 0, 1)).as("en_cero"),
      count(when(col("valor").isNull, 1)).as("nulos"),
      format_number(max("valor"), 0).as("el_mayor")
    ).show(false)

    // 7) Los contratos en cero: ¿de qué tipo son y qué dicen?
    val enCero = valores.filter(col("valor") === 0)
    enCero.groupBy("tipo_de_contrato", "modalidad_de_contratacion")
      .count().orderBy(desc("count")).show(false)
    enCero.select(substring(col("objeto_del_contrato"), 1, 90).as("objeto")).show(25, false)

    spark.stop()
  }
}