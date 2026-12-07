package radar

import org.apache.spark.sql.{Column, DataFrame}
import org.apache.spark.sql.expressions.Window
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

  /** El documento solo con dígitos. A un NIT de 10 dígitos que empieza en 8 o 9 se le quita
    * el último, que es el dígito de verificación: "900123456-7" → "900123456".
    * Sin dígitos ("No Definido") → NULL.
    */
  def documentoLimpio(doc: Column): Column = {
    val digitos = regexp_replace(doc, "[^0-9]", "")
    when(digitos.rlike("^[89][0-9]{9}$"), substring(digitos, 1, 9))
      .when(digitos =!= "", digitos)
  }

  /** Ley 1581: las personas jurídicas se conservan; de las personas naturales
    * el documento pasa a SHA-256 con sal y el nombre no se guarda.
    * Persona jurídica = NIT de 9 dígitos que empieza en 8 o 9. Un comerciante
    * persona natural también tiene NIT, pero es su cédula (7, 8 o 10 dígitos).
    */
  def protegerPersonas(df: DataFrame, sal: String): DataFrame = {
    val doc = documentoLimpio(col("documento_proveedor"))
    val esEmpresa = col("tipodocproveedor") === "NIT" && doc.rlike("^[89][0-9]{8}$")
    df.withColumn("tipo_proveedor", when(esEmpresa, "Empresa").otherwise("Persona natural"))
      .withColumn("proveedor_id", when(esEmpresa, doc).otherwise(sha2(concat(lit(sal), doc), 256)))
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
        when(col("valor") >= 1e12, "valor desproporcionado"),      // 1 billón de pesos o más
        when(col("tipodocproveedor") === "Tarjeta de Identidad", "documento de menor de edad"),
        when(col("ciudad") === "No Definido", "ciudad sin definir"),
        when(col("duracion_dias").isNull, "duración ilegible"),
        when(col("fecha_firma").isNull, "sin fecha de firma")))
      .withColumn("alerta_calidad", when(col("alerta_calidad") =!= "", col("alerta_calidad")))
  }

  /** Un contrato que vale esto o más veces el siguiente más grande de su entidad es atípico */
  val VecesAtipico = 20

  /** Valor atípico en su entidad: se compara el contrato más grande de cada entidad con el siguiente.
    * Un error de digitación (ceros de más) multiplica por 100 o por 1.000; en Nariño, los proyectos
    * grandes reales quedan por debajo de 20 veces. Solo en entidades con 20 contratos o más con valor:
    * con pocos contratos, que uno sea mucho más grande es normal.
    * (Un z-score robusto, con logaritmo y MAD, marcaba 2.220 contratos: la cola larga es legítima.)
    */
  def marcarValorAtipico(df: DataFrame): DataFrame = {
    val entidad = Window.partitionBy("nit_entidad")
    val deMayorAMenor = entidad.orderBy(col("valor").desc_nulls_last)
    val conValor = sum(when(col("valor") > 0, 1).otherwise(0)).over(entidad)
    val esElMayor = row_number().over(deMayorAMenor) === 1
    val siguiente = lead(col("valor"), 1).over(deMayorAMenor).cast("double")

    df.withColumn("veces_siguiente",
        when(esElMayor && conValor >= 20 && siguiente > 0, round(col("valor").cast("double") / siguiente, 1)))
      .withColumn("alerta_calidad", concat_ws("; ", col("alerta_calidad"),
        when(col("veces_siguiente") >= VecesAtipico, "valor atípico en su entidad")))
      .withColumn("alerta_calidad", when(col("alerta_calidad") =!= "", col("alerta_calidad")))
  }

  /** Contratos cuyo valor no se suma en los indicadores de oro: se revisan aparte */
  def valorSospechoso: Column =
    coalesce(col("alerta_calidad"), lit("")).rlike("valor desproporcionado|valor atípico")
}
