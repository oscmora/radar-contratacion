package radar

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions._

object Concentracion {
  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder()
      .appName("concentracion")
      .master("local[*]")
      .getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    spark.conf.set("spark.sql.shuffle.partitions", "4")

    val plata = spark.read.parquet("datos/plata/contratos")

    // Gobiernos locales actuales (2024-2027), sin prestación de servicios y sin contratos en cero
    val base = plata
      .filter(col("fecha_firma") >= "2024-01-01")
      .filter(col("tipo_de_contrato") =!= "Prestación de servicios")
      .filter(col("valor") > 0)
      .filter(!Reglas.valorSospechoso)             // un valor mal digitado inflaría el índice: se revisa aparte
      .filter(col("proveedor_id").isNotNull)       // sin documento no se sabe quién es

    // Nombre más reciente de cada entidad (la llave es el NIT)
    val nombres = plata.groupBy("nit_entidad")
      .agg(max_by(col("nombre_entidad"), col("fecha_firma")).as("entidad"))

    // NIT que también aparecen como entidad contratante: otra entidad pública
    val nitsPublicos = plata.select(col("nit_entidad").as("proveedor_id")).distinct()
      .withColumn("es_entidad", lit(true))

    // ── Paso 1: cuánto recibió cada contratista en cada entidad ──
    val porContratista = base
      .groupBy("nit_entidad", "proveedor_id")
      .agg(
        first("tipo_proveedor").as("tipo_proveedor"),
        max_by(col("proveedor_nombre"), col("fecha_firma")).as("proveedor_nombre"),
        count("*").as("contratos"),
        sum("valor").as("valor"))
      .join(nitsPublicos, Seq("proveedor_id"), "left")

    // ── Paso 2: participación de cada contratista dentro de su entidad ──
    val enLaEntidad = Window.partitionBy("nit_entidad")
    val conParticipacion = porContratista
      .withColumn("participacion", col("valor") / sum("valor").over(enLaEntidad) * 100)

    // ── Paso 3: indicadores por entidad ──
    val nombreVisible = when(col("tipo_proveedor") === "Empresa", col("proveedor_nombre"))
      .otherwise("Persona natural (protegida)")

    val concentracion = conParticipacion
      .groupBy("nit_entidad")
      .agg(
        sum("contratos").as("contratos"),
        count("*").as("contratistas"),
        max_by(nombreVisible, col("valor")).as("mayor_contratista"),
        max_by(col("contratos"), col("valor")).as("contratos_mayor"),       // 1 solo contrato → revisar ese contrato
        max_by(coalesce(col("es_entidad"), lit(false)), col("valor")).as("mayor_es_entidad"),
        round(max("participacion"), 1).as("pct_mayor"),
        round(sum(pow(col("participacion"), 2))).cast("int").as("hhi"))
      .filter(col("contratos") >= 20)
      .withColumn("nivel",
        when(col("hhi") > 2500, "Alta")
        .when(col("hhi") >= 1500, "Moderada")
        .otherwise("Baja"))
      .join(nombres, "nit_entidad")
      .orderBy(desc("hhi"))

    println(s"== Entidades con 20 o más contratos: ${concentracion.count()}")
    concentracion.groupBy("nivel").count().show()
    concentracion
      .select("entidad", "contratos", "contratistas", "hhi", "nivel", "pct_mayor", "contratos_mayor", "mayor_es_entidad", "mayor_contratista")
      .show(12, false)

    concentracion.write.mode("overwrite").parquet("datos/oro/concentracion")
    spark.stop()
  }
}
