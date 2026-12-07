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
    // Desde 2024: los gobiernos locales actuales, el mismo periodo de la concentración
    val directa = col("familia_modalidad") === "Directa"

    val porEntidad = conFamilia
      .filter(col("fecha_firma") >= "2024-01-01")
      .filter(col("tipo_de_contrato") =!= "Prestación de servicios")   // esa casi siempre es directa por ley
      .filter(!Reglas.valorSospechoso)                                 // valores atípicos: se revisan aparte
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
    porEntidad.write.mode("overwrite").parquet("datos/oro/directa_por_entidad")

    // ── ORO 2: ley de garantías — contratación directa mes a mes ──
    // La veda prohibió la contratación directa del 31-ene-2026 a la 2.ª vuelta (21-jun-2026)
    val porMes = conFamilia
      .filter(directa && col("fecha_firma").between("2024-07-01", "2026-10-31"))
      .withColumn("mes", date_format(col("fecha_firma"), "yyyy-MM"))
      .groupBy("mes")
      .agg(count("*").as("contratos"))
      .withColumn("periodo", when(col("mes").between("2026-02", "2026-06"), "veda").otherwise(""))
      .orderBy("mes")

    porMes.withColumn("grafica", expr("repeat('█', int(contratos / 80))")).show(30, false)
    porMes.write.mode("overwrite").parquet("datos/oro/directa_por_mes")

    // ── ORO 3: contratos con valor atípico para su entidad, para revisarlos uno por uno ──
    // Sin el contratista ni el objeto del contrato: el objeto a veces trae nombres de personas
    val atipicos = plata.filter(Reglas.valorSospechoso)
      .select("id_contrato", "nit_entidad", "nombre_entidad", "fecha_firma", "tipo_de_contrato",
              "valor", "duracion_dias", "veces_siguiente")
      .orderBy(desc("veces_siguiente"))

    atipicos.drop("id_contrato", "nit_entidad").show(false)
    atipicos.write.mode("overwrite").parquet("datos/oro/valores_atipicos")

    spark.stop()
  }
}
