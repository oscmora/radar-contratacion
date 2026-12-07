package radar

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._

object DetectarCambios {
  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder()
      .appName("detectar-cambios")
      .master("local[*]")
      .getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    spark.conf.set("spark.sql.shuffle.partitions", "8")

    val todas = spark.read
      .option("header", "true")
      .option("multiLine", "true")
      .option("escape", "\"")
      .csv("datos/bronce/secop")

    // Las dos fotos más recientes: la de hoy y la anterior
    val cargas = todas.select("carga").distinct().orderBy(desc("carga")).limit(2).collect().map(_.get(0))
    require(cargas.length == 2, "Hacen falta al menos dos fotos para comparar")
    val (hoy, antes) = (cargas(0), cargas(1))
    println(s"== Comparando la foto $hoy con la del $antes")

    // La HUELLA resume toda la fila: si cambia cualquier campo, cambia la huella.
    // coalesce(x, "") para que un vacío no "corra" los campos y dos filas distintas den la misma huella
    val columnas = todas.columns.filter(_ != "carga")
    def foto(carga: Any): DataFrame = todas
      .filter(col("carga") === carga)
      .withColumn("huella", sha2(concat_ws("|", columnas.map(c => coalesce(col(c), lit(""))): _*), 256))

    val vieja = foto(antes).as("v")
    val nueva = foto(hoy).as("n")

    // FULL OUTER JOIN: trae los que están en las dos, solo en la vieja o solo en la nueva
    val cambios = vieja.join(nueva, col("v.id_contrato") === col("n.id_contrato"), "full_outer")
      .select(
        coalesce(col("n.id_contrato"), col("v.id_contrato")).as("id_contrato"),
        when(col("v.id_contrato").isNull, "nuevo")
          .when(col("n.id_contrato").isNull, "desaparecido")
          .when(col("v.huella") =!= col("n.huella"), "modificado")
          .otherwise("sin cambio").as("tipo_cambio"),
        concat_ws(", ",
          when(col("v.estado_contrato") =!= col("n.estado_contrato"), "estado"),
          when(col("v.valor_del_contrato") =!= col("n.valor_del_contrato"), "valor"),
          when(col("v.valor_pagado") =!= col("n.valor_pagado"), "valor pagado"),
          when(col("v.dias_adicionados") =!= col("n.dias_adicionados"), "días adicionados"),
          when(col("v.fecha_de_fin_del_contrato") =!= col("n.fecha_de_fin_del_contrato"), "fecha de fin")
        ).as("que_cambio"),
        col("v.estado_contrato").as("estado_antes"), col("n.estado_contrato").as("estado_ahora"))

    cambios.groupBy("tipo_cambio").count().orderBy(desc("count")).show(false)
    cambios.filter(col("tipo_cambio") === "modificado")
      .groupBy("que_cambio").count().orderBy(desc("count")).show(10, false)

    // La bitácora de cambios del día (sin los "sin cambio"); correrlo dos veces el mismo día la reemplaza
    cambios.filter(col("tipo_cambio") =!= "sin cambio")
      .write.mode("overwrite").parquet(s"datos/plata/cambios/carga=$hoy")

    spark.stop()
  }
}