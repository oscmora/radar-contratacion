package radar

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

object BronceAPlata {
  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder()
      .appName("bronce-a-plata")
      .master("local[*]")
      .getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    spark.conf.set("spark.sql.shuffle.partitions", "8")

    // ── BRONCE: Spark lee todas las fotos y crea la columna `carga` con el nombre de cada carpeta ──
    val todas = spark.read
      .option("header", "true")
      .option("multiLine", "true")
      .option("escape", "\"")
      .csv("datos/bronce/secop")
    val ultima = todas.agg(max("carga")).first().get(0)
    val bronce = todas.filter(col("carga") === ultima)       // solo la foto más reciente
    println(s"== Foto usada: $ultima, con ${bronce.count()} contratos")

    // ── PLATA, paso 1: tipos y formatos ─────────────────────
    val conTipos = bronce
      .withColumn("estado_contrato", Reglas.primeraMayuscula(col("estado_contrato")))
      .withColumn("valor", col("valor_del_contrato").cast("decimal(18,2)"))
      .withColumn("fecha_firma", to_date(col("fecha_de_firma")))
      .withColumn("duracion_dias", Reglas.duracionEnDias(col("duraci_n_del_contrato")))

    // ── PLATA, pasos 2 y 3: proteger a las personas y marcar alertas ──
    val sal = sys.env.getOrElse("RADAR_SAL", sys.error("Falta la variable RADAR_SAL"))
    val conAlertas = Reglas.marcarValorAtipico(Reglas.marcarAlertas(Reglas.protegerPersonas(conTipos, sal)))

    // ── PLATA, paso 4: columnas limpias y Parquet por mes ───
    val plata = conAlertas
      .withColumn("anio_mes", coalesce(date_format(col("fecha_firma"), "yyyy-MM"), lit("sin-fecha")))
      .select(
        col("id_contrato"), col("proceso_de_compra"),
        col("nombre_entidad"), col("nit_entidad"), col("departamento"), col("ciudad"),
        col("orden"), col("sector"),
        col("tipo_de_contrato"), col("modalidad_de_contratacion"),
        col("justificacion_modalidad_de").as("justificacion_modalidad"),
        col("estado_contrato"), col("fecha_firma"),
        to_date(col("fecha_de_inicio_del_contrato")).as("fecha_inicio"),
        to_date(col("fecha_de_fin_del_contrato")).as("fecha_fin"),
        col("tipo_proveedor"), col("proveedor_id"), col("proveedor_nombre"), col("es_pyme"),
        col("valor"), col("valor_pagado").cast("decimal(18,2)").as("valor_pagado"),
        col("dias_adicionados").cast("int").as("dias_adicionados"),
        col("duracion_dias"), col("objeto_del_contrato").as("objeto"),
        col("veces_siguiente"), col("alerta_calidad"), col("anio_mes"))

    plata.write
      .mode("overwrite")
      .partitionBy("anio_mes")          // una carpeta por mes, no por día: evita miles de archivos chiquitos
      .parquet("datos/plata/contratos")

    val leida = spark.read.parquet("datos/plata/contratos")
    println(s"== Plata escrita: ${leida.count()} contratos, ${leida.select("id_contrato").distinct().count()} id distintos")
    leida.groupBy("alerta_calidad").count().orderBy(desc("count")).show(false)

    spark.stop()
  }
}
