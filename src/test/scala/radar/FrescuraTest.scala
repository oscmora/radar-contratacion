package radar

import java.nio.file.Files
import java.time.LocalDate
import org.scalatest.funsuite.AnyFunSuite

class FrescuraTest extends AnyFunSuite {
  private def d(s: String) = LocalDate.parse(s)
  private val hoy = d("2026-12-07")
  private def nivel(r: Seq[Frescura.Revision], nombre: String) = r.find(_.nombre == nombre).get.nivel

  test("todo al día: foto de hoy, firmas recientes y no faltan contratos") {
    val r = Frescura.revisar(hoy, hoy, Some(d("2026-12-03")), 88241L, Some((d("2026-12-05"), 88241L)))
    assert(r.forall(_.nivel == "ok"))
  }

  test("una ingesta que no corre hace días es un aviso") {
    val r = Frescura.revisar(hoy, d("2026-12-03"), Some(d("2026-12-02")), 88241L, None)
    assert(nivel(r, "Ingesta") == "aviso")
  }

  test("más de 5 días sin contratos firmados en la fuente es un aviso, no un error") {
    val r = Frescura.revisar(hoy, hoy, Some(d("2026-11-30")), 88241L, None)
    assert(nivel(r, "Fuente") == "aviso")
    assert(nivel(Frescura.revisar(hoy, hoy, Some(d("2026-12-02")), 88241L, None), "Fuente") == "ok")
  }

  test("una foto con muchos contratos menos es un error; una baja pequeña no") {
    val antes = Some((d("2026-12-05"), 88241L))
    assert(nivel(Frescura.revisar(hoy, hoy, Some(d("2026-12-03")), 60000L, antes), "Volumen") == "error")
    // la fuente a veces borra unos pocos contratos: dentro del 1 % no detiene nada
    assert(nivel(Frescura.revisar(hoy, hoy, Some(d("2026-12-03")), 88000L, antes), "Volumen") == "ok")
  }

  test("una descarga a medias no cuenta como foto") {
    val carpeta = Files.createTempDirectory("bronce")
    Seq("carga=2026-12-05", "carga=2026-12-07", "_en_curso_2026-12-08", "carga=2026-12-08__en_curso")
      .foreach(n => Files.createDirectory(carpeta.resolve(n)))
    assert(Frescura.fotos(carpeta.toString) == Seq(d("2026-12-07"), d("2026-12-05")))
  }
}
