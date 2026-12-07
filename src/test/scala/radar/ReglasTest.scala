package radar

import java.sql.Date
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions.col
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite

/** Pruebas de las reglas de plata con tablas pequeñas inventadas. */
class ReglasTest extends AnyFunSuite with BeforeAndAfterAll {

  lazy val spark: SparkSession = SparkSession.builder()
    .master("local[1]")
    .appName("pruebas")
    .getOrCreate()
  import spark.implicits._

  override def afterAll(): Unit = spark.stop()

  test("la duración se convierte a días y lo ilegible queda en NULL") {
    val textos = Seq("2 Dia(s)", "3 Semana(s)", "9 Mes(es)", "1 Año(s)", "Dia(s)", "No definido").toDF("texto")
    val dias = textos.select(Reglas.duracionEnDias(col("texto"))).as[Option[Int]].collect().toSeq
    assert(dias == Seq(Some(2), Some(21), Some(270), Some(365), None, None))
  }

  test("el estado queda con la primera letra en mayúscula") {
    val estados = Seq("terminado", "cedido", "En ejecución").toDF("estado")
    val r = estados.select(Reglas.primeraMayuscula(col("estado"))).as[String].collect().toSeq
    assert(r == Seq("Terminado", "Cedido", "En ejecución"))
  }

  test("las personas naturales quedan protegidas y las empresas no") {
    val contratos = Seq(
      ("NIT", "900123456", "EMPRESA DE PRUEBA SAS"),
      ("Cédula de Ciudadanía", "12345678", "PERSONA DE PRUEBA")
    ).toDF("tipodocproveedor", "documento_proveedor", "proveedor_adjudicado")

    val protegida = Reglas.protegerPersonas(contratos, "sal-de-prueba")
    val Array(empresa, persona) = protegida.collect()

    assert(empresa.getAs[String]("proveedor_id") == "900123456")
    assert(empresa.getAs[String]("proveedor_nombre") == "EMPRESA DE PRUEBA SAS")
    assert(persona.getAs[String]("proveedor_id") != "12345678")       // la cédula no aparece
    assert(persona.getAs[String]("proveedor_id").length == 64)        // es un SHA-256
    assert(persona.getAs[String]("proveedor_nombre") == null)         // el nombre no se guarda
    assert(!protegida.columns.contains("documento_proveedor"))        // la columna original se va
  }

  test("un comodato en cero no es alerta; otro contrato en cero sí") {
    val hoy = Some(Date.valueOf("2026-01-15"))
    val contratos = Seq(
      ("Comodato",                "entrega a título de comodato", 0.0,   "NIT", "Pasto",       Some(30), hoy),
      ("Prestación de servicios", "apoyo a la gestión",           0.0,   "NIT", "Pasto",       Some(30), hoy),
      ("Prestación de servicios", "apoyo a la gestión",           100.0, "NIT", "No Definido", None,     None)
    ).toDF("tipo_de_contrato", "objeto_del_contrato", "valor", "tipodocproveedor", "ciudad",
           "duracion_dias", "fecha_firma")

    val alertas = Reglas.marcarAlertas(contratos).select("alerta_calidad").as[Option[String]].collect().toSeq
    assert(alertas == Seq(
      None,
      Some("valor en cero"),
      Some("ciudad sin definir; duración ilegible; sin fecha de firma")))
  }
}
