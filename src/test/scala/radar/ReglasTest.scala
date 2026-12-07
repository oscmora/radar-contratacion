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

  test("las personas naturales quedan protegidas, aunque tengan NIT") {
    val contratos = Seq(
      ("NIT",                  "900123456",   "EMPRESA DE PRUEBA SAS"),
      ("NIT",                  "900123456-7", "EMPRESA DE PRUEBA SAS"),   // con dígito de verificación
      ("Cédula de Ciudadanía", "12345678",    "PERSONA DE PRUEBA"),
      ("NIT",                  "12345678",    "PERSONA DE PRUEBA"),       // comerciante: su NIT es la cédula
      ("NIT",                  "No Definido", "SIN DOCUMENTO")
    ).toDF("tipodocproveedor", "documento_proveedor", "proveedor_adjudicado")

    val protegida = Reglas.protegerPersonas(contratos, "sal-de-prueba")
    val filas   = protegida.collect()
    val ids     = filas.map(_.getAs[String]("proveedor_id"))
    val nombres = filas.map(_.getAs[String]("proveedor_nombre"))

    assert(ids(0) == "900123456" && ids(1) == "900123456")   // la misma empresa, un solo id
    assert(nombres(0) == "EMPRESA DE PRUEBA SAS")              // de la empresa sí se guarda el nombre
    assert(ids(2).length == 64)                                // la cédula pasa a SHA-256
    assert(ids(3) == ids(2))                                   // la misma persona, el mismo id, aunque venga como NIT
    assert(nombres(2) == null && nombres(3) == null)           // su nombre no se guarda
    assert(ids(4) == null)                                     // sin documento no hay id
    assert(!protegida.columns.contains("documento_proveedor")) // la columna original se va
  }

  test("alertas de valor: comodato en cero no; otro en cero sí; 1 billón o más es desproporcionado") {
    val hoy = Some(Date.valueOf("2026-01-15"))
    val contratos = Seq(
      ("Comodato",                "entrega a título de comodato", 0.0,               "NIT", "Pasto",       Some(30), hoy),
      ("Prestación de servicios", "apoyo a la gestión",           0.0,               "NIT", "Pasto",       Some(30), hoy),
      ("Prestación de servicios", "apoyo logístico",              944187311000000.0, "NIT", "Pasto",       Some(60), hoy),
      ("Prestación de servicios", "apoyo a la gestión",           100.0,             "NIT", "No Definido", None,     None)
    ).toDF("tipo_de_contrato", "objeto_del_contrato", "valor", "tipodocproveedor", "ciudad",
           "duracion_dias", "fecha_firma")

    val alertas = Reglas.marcarAlertas(contratos).select("alerta_calidad").as[Option[String]].collect().toSeq
    assert(alertas == Seq(
      None,
      Some("valor en cero"),
      Some("valor desproporcionado"),
      Some("ciudad sin definir; duración ilegible; sin fecha de firma")))
  }

  test("valor atípico: el mayor contrato vale 20 veces o más que el siguiente de su entidad") {
    // n contratos de 1 millón y uno más grande, que ya trae otra alerta
    def entidad(nit: String, n: Int, mayor: Double) =
      (1 until n).map(_ => (nit, 1000000.0, Option.empty[String])) :+ ((nit, mayor, Some("ciudad sin definir")))
    val contratos = (
      entidad("800000001", 20, 50000000.0) ++    // 50 veces el siguiente → atípico
      entidad("800000002", 20, 10000000.0) ++    // 10 veces → normal
      entidad("800000003", 5, 100000000.0)       // 100 veces, pero la entidad tiene solo 5 contratos → normal
    ).toDF("nit_entidad", "valor", "alerta_calidad")

    val mayores = Reglas.marcarValorAtipico(contratos)
      .filter(col("valor") > 1000000).orderBy("nit_entidad")
      .select("veces_siguiente", "alerta_calidad").as[(Option[Double], String)].collect().toSeq
    assert(mayores == Seq(
      (Some(50.0), "ciudad sin definir; valor atípico en su entidad"),   // la alerta se suma a la que traía
      (Some(10.0), "ciudad sin definir"),
      (None,       "ciudad sin definir")))
    assert(Reglas.marcarValorAtipico(contratos).filter(Reglas.valorSospechoso).count() == 1)
  }
}
