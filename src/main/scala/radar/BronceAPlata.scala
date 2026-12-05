package radar

import org.apache.spark.sql.{Column, SparkSession}
import org.apache.spark.sql.functions._

object BronceAPlata {

  // "terminado" → "Terminado": primera letra en mayúscula, el resto igual
  def primeraMayuscula(c: Column): Column =
    concat(upper(substring(c, 1, 1)), substring(c, 2, 1000))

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
    val numero = regexp_extract(col("duraci_n_del_contrato"), """(\d+)""", 1).cast("int")
    val unidad = regexp_extract(col("duraci_n_del_contrato"), """\d+\s+(.*)""", 1)

    val conTipos = bronce
      .withColumn("estado_contrato", primeraMayuscula(col("estado_contrato")))
      .withColumn("valor", col("valor_del_contrato").cast("decimal(18,2)"))
      .withColumn("fecha_firma", to_date(col("fecha_de_firma")))
      .withColumn("duracion_dias",
        when(unidad === "Dia(s)",    numero)
        .when(unidad === "Semana(s)", numero * 7)
        .when(unidad === "Mes(es)",   numero * 30)
        .when(unidad === "Año(s)",    numero * 365))

    // ── PLATA, paso 2: proteger a las personas (Ley 1581) ───
    val sal = sys.env.getOrElse("RADAR_SAL", sys.error("Falta la variable RADAR_SAL"))
    val esEmpresa = col("tipodocproveedor") === "NIT"

    val protegida = conTipos
      .withColumn("tipo_proveedor", when(esEmpresa, "Empresa").otherwise("Persona natural"))
      .withColumn("proveedor_id",
        when(esEmpresa, col("documento_proveedor"))
        .otherwise(sha2(concat(lit(sal), col("documento_proveedor")), 256)))
      .withColumn("proveedor_nombre", when(esEmpresa, col("proveedor_adjudicado")))
      .drop("documento_proveedor", "proveedor_adjudicado")

    // ── PLATA, paso 3: alertas de calidad (se marcan, no se borran) ──
    val objeto = lower(col("objeto_del_contrato"))
    val esSinPago = col("tipo_de_contrato") === "Comodato" ||
      objeto.contains("aunar esfuerzos") || objeto.contains("cooperación")

    val conAlertas = protegida.withColumn("alerta_calidad", concat_ws("; ",
      when(col("valor") === 0 && !esSinPago, "valor en cero"),
      when(col("tipodocproveedor") === "Tarjeta de Identidad", "documento de menor de edad"),
      when(col("ciudad") === "No Definido", "ciudad sin definir"),
      when(col("duracion_dias").isNull, "duración ilegible"),
      when(col("fecha_firma").isNull, "sin fecha de firma")
    )).withColumn("alerta_calidad", when(col("alerta_calidad") =!= "", col("alerta_calidad")))  // vacío → NULL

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
        col("alerta_calidad"), col("anio_mes"))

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