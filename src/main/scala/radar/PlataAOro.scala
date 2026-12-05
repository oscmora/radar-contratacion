package radar

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

object PlataAOro {
  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder()
      .appName("plata-a-oro")
      .master("local[*]")
      .getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    spark.conf.set("spark.sql.shuffle.partitions", "4")

    val plata = spark.read.parquet("datos/plata/contratos")

    // Modalidad en familias: sin tildes ni mayúsculas, y las variantes juntas
    val m = translate(lower(col("modalidad_de_contratacion")), "áéíóú", "aeiou")
    val conFamilia = plata.withColumn("familia_modalidad",
      when(m.contains("directa"),             "Directa")
      .when(m.contains("regimen especial"),   "Régimen especial")
      .when(m.contains("minima cuantia"),     "Mínima cuantía")
      .when(m.contains("seleccion abreviada"),"Selección abreviada")
      .when(m.contains("licitacion"),         "Licitación")
      .when(m.contains("concurso"),           "Concurso de méritos")
      .otherwise("Otra"))

    conFamilia.groupBy("familia_modalidad").count().orderBy(desc("count")).show(false)

    // ── ORO 1: % de plata en contratación directa, por NIT y sin prestación de servicios ──
    val directa = col("familia_modalidad") === "Directa"

    val porEntidad = conFamilia
      .filter(col("tipo_de_contrato") =!= "Prestación de servicios")   // esa casi siempre es directa por ley
      .groupBy("nit_entidad")                                          // la llave es el NIT, no el nombre
      .agg(
        max_by(col("nombre_entidad"), col("fecha_firma")).as("entidad"),  // el nombre más reciente
        count("*").as("contratos"),
        sum("valor").as("valor_total"),
        sum(when(directa, col("valor")).otherwise(0)).as("valor_directa"))
      .withColumn("pct_directa", round(col("valor_directa") / col("valor_total") * 100, 1))
      .filter(col("contratos") >= 20)
      .orderBy(desc("pct_directa"))

    porEntidad.select("entidad", "contratos", "pct_directa").show(10, false)

    // ── ORO 2: ley de garantías — contratación directa mes a mes ──
    // La veda prohibió la contratación directa del 31-ene-2026 a la 2.ª vuelta (21-jun-2026)
    val porMes = conFamilia
      .filter(directa && col("fecha_firma").between("2024-07-01", "2026-10-31"))
      .withColumn("mes", date_format(col("fecha_firma"), "yyyy-MM"))
      .groupBy("mes")
      .agg(count("*").as("contratos"))
      .withColumn("periodo", when(col("mes").between("2026-02", "2026-06"), "veda").otherwise(""))
      .withColumn("grafica", expr("repeat('█', int(contratos / 80))"))
      .orderBy("mes")

    porMes.show(20, false)

    spark.stop()
  }
}