package radar

import org.apache.spark.sql.{Column, DataFrame}
import org.apache.spark.sql.functions._

/** Reglas de limpieza de la capa plata.
  * Son funciones puras: reciben columnas o tablas y devuelven otras nuevas,
  * así que se pueden probar con tablas pequeñas inventadas.
  */
object Reglas {

  /** "terminado" → "Terminado": primera letra en mayúscula, el resto igual */
  def primeraMayuscula(c: Column): Column =
    concat(upper(substring(c, 1, 1)), substring(c, 2, 1000))

  /** "2 Dia(s)" → 2, "9 Mes(es)" → 270; si no se puede leer, NULL */
  def duracionEnDias(texto: Column): Column = {
    val numero = regexp_extract(texto, """(\d+)""", 1).cast("int")
    val unidad = regexp_extract(texto, """\d+\s+(.*)""", 1)
    when(unidad === "Dia(s)",    numero)
      .when(unidad === "Semana(s)", numero * 7)
      .when(unidad === "Mes(es)",   numero * 30)
      .when(unidad === "Año(s)",    numero * 365)
  }

  /** Ley 1581: las empresas (NIT) se conservan; de las personas naturales
    * el documento pasa a SHA-256 con sal y el nombre no se guarda.
    */
  def protegerPersonas(df: DataFrame, sal: String): DataFrame = {
    val esEmpresa = col("tipodocproveedor") === "NIT"
    df.withColumn("tipo_proveedor", when(esEmpresa, "Empresa").otherwise("Persona natural"))
      .withColumn("proveedor_id",
        when(esEmpresa, col("documento_proveedor"))
        .otherwise(sha2(concat(lit(sal), col("documento_proveedor")), 256)))
      .withColumn("proveedor_nombre", when(esEmpresa, col("proveedor_adjudicado")))
      .drop("documento_proveedor", "proveedor_adjudicado")
  }

  /** Alertas de calidad: se marcan, no se borran. NULL = sin alertas */
  def marcarAlertas(df: DataFrame): DataFrame = {
    val objeto = lower(col("objeto_del_contrato"))
    val esSinPago = col("tipo_de_contrato") === "Comodato" ||
      objeto.contains("aunar esfuerzos") || objeto.contains("cooperación")

    df.withColumn("alerta_calidad", concat_ws("; ",
        when(col("valor") === 0 && !esSinPago, "valor en cero"),
        when(col("tipodocproveedor") === "Tarjeta de Identidad", "documento de menor de edad"),
        when(col("ciudad") === "No Definido", "ciudad sin definir"),
        when(col("duracion_dias").isNull, "duración ilegible"),
        when(col("fecha_firma").isNull, "sin fecha de firma")))
      .withColumn("alerta_calidad", when(col("alerta_calidad") =!= "", col("alerta_calidad")))
  }
}
