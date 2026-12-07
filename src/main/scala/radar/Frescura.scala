package radar

import java.io.File
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Paths}
import java.text.NumberFormat
import java.time.LocalDate
import java.time.format.DateTimeFormatter
import java.time.temporal.ChronoUnit.DAYS
import java.util.Locale
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

/** Revisa la foto más reciente ANTES de pasarla a plata: una «compuerta» del pipeline.
  *  - aviso: los datos son viejos pero correctos → se sigue y el tablero lo dice.
  *  - error: los datos están incompletos → termina con código 1 y plata no se toca.
  * Escribe el resultado en docs/indicadores/frescura.json para el tablero.
  */
object Frescura {
  // De 2024 a 2026, el hueco más largo sin contratos firmados en Nariño fue de 5 días (Semana Santa de 2026)
  val MaxDiasSinFirma = 5
  // Más del 1 % de contratos menos que la foto anterior: descarga incompleta o datos borrados en la fuente
  val MaxBajaPct = 1.0

  case class Revision(nombre: String, nivel: String, detalle: String)   // nivel: ok, aviso o error

  private val es = new Locale("es", "CO")
  private def dia(f: LocalDate) = f.format(DateTimeFormatter.ofPattern("d 'de' MMMM", es))
  private def num(n: Long) = NumberFormat.getIntegerInstance(es).format(n)

  /** Las fotos completas, de la más reciente a la más vieja. Una carga a medias no cuenta. */
  def fotos(carpeta: String = "datos/bronce/secop"): Seq[LocalDate] =
    Option(new File(carpeta).list()).getOrElse(Array.empty[String]).toSeq
      .filter(_.matches("carga=[0-9]{4}-[0-9]{2}-[0-9]{2}"))
      .map(n => LocalDate.parse(n.stripPrefix("carga=")))
      .sortWith(_.isAfter(_))

  /** Las tres revisiones. Sin Spark: recibe los números ya calculados, así se prueba fácil. */
  def revisar(hoy: LocalDate, foto: LocalDate, ultimaFirma: Option[LocalDate], contratos: Long,
              anterior: Option[(LocalDate, Long)]): Seq[Revision] = {
    val diasFoto = DAYS.between(foto, hoy)
    val ingesta =
      if (diasFoto <= 1) Revision("Ingesta", "ok", s"La foto más reciente es del ${dia(foto)}.")
      else Revision("Ingesta", "aviso",
        s"La foto más reciente es del ${dia(foto)}: la ingesta no corre hace $diasFoto días.")

    val fuente = ultimaFirma match {
      case None => Revision("Fuente", "error", "La foto no trae ninguna fecha de firma.")
      case Some(f) =>
        val sinFirmas = DAYS.between(f, foto)
        if (sinFirmas <= MaxDiasSinFirma)
          Revision("Fuente", "ok", s"El contrato firmado más reciente es del ${dia(f)}.")
        else Revision("Fuente", "aviso",
          s"La fuente no trae contratos firmados después del ${dia(f)}: $sinFirmas días sin contratos " +
          s"nuevos, y lo normal es máximo $MaxDiasSinFirma.")
    }

    val volumen = anterior match {
      case None => Revision("Volumen", "ok", s"${num(contratos)} contratos. Es la primera foto: no hay con qué comparar.")
      case Some((fechaAntes, antes)) =>
        val cambio = contratos - antes
        val bajaPct = if (antes == 0) 0.0 else -cambio * 100.0 / antes
        val frase =
          if (cambio > 0) s"${num(cambio)} más que la foto del ${dia(fechaAntes)}"
          else if (cambio < 0) s"${num(-cambio)} menos que la foto del ${dia(fechaAntes)}"
          else s"igual que la foto del ${dia(fechaAntes)}"
        if (bajaPct > MaxBajaPct)
          Revision("Volumen", "error", s"${num(contratos)} contratos, $frase: descarga incompleta o datos borrados en la fuente.")
        else Revision("Volumen", "ok", s"${num(contratos)} contratos, $frase.")
    }

    Seq(ingesta, fuente, volumen)
  }

  private def texto(s: String) = "\"" + s.replace("\\", "\\\\").replace("\"", "\\\"") + "\""

  def main(args: Array[String]): Unit = {
    val lista = fotos()
    require(lista.nonEmpty, "No hay fotos en datos/bronce/secop: corre primero la ingesta")

    val spark = SparkSession.builder()
      .appName("frescura")
      .master("local[*]")
      .getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    def leer(f: LocalDate) = spark.read
      .option("header", "true")
      .option("multiLine", "true")
      .option("escape", "\"")
      .csv(s"datos/bronce/secop/carga=$f")

    val foto = lista.head
    val firma = to_date(col("fecha_de_firma"))
    // Las fechas de firma en el futuro son errores de digitación: no cuentan como «la más reciente»
    val fila = leer(foto).agg(count(lit(1)), max(when(firma <= lit(java.sql.Date.valueOf(foto)), firma))).first()
    val contratos = fila.getLong(0)
    val ultimaFirma = Option(fila.getDate(1)).map(_.toLocalDate)
    val anterior = lista.lift(1).map(f => (f, leer(f).count()))
    spark.stop()

    val revisiones = revisar(LocalDate.now, foto, ultimaFirma, contratos, anterior)
    val estado = Seq("error", "aviso", "ok").find(n => revisiones.exists(_.nivel == n)).get
    revisiones.foreach(r => println(s"== ${r.nivel.toUpperCase} · ${r.nombre}: ${r.detalle}"))

    val json =
      s"""{"revisado": "${LocalDate.now}", "estado": "$estado", "foto": "$foto",
         | "ultima_firma": ${ultimaFirma.map(f => texto(f.toString)).getOrElse("null")}, "contratos": $contratos,
         | "revisiones": [
         |${revisiones.map(r => s"""  {"nombre": ${texto(r.nombre)}, "nivel": "${r.nivel}", "detalle": ${texto(r.detalle)}}""").mkString(",\n")}
         | ]}
         |""".stripMargin
    val destino = Paths.get("docs/indicadores")
    Files.createDirectories(destino)
    Files.write(destino.resolve("frescura.json"), json.getBytes(StandardCharsets.UTF_8))

    if (estado == "error") {
      println("== La foto no pasa la revisión: no se sigue a plata. Revisa la ingesta y vuelve a correrla.")
      sys.exit(1)   // código de salida 1: sbt (o el orquestador) se detiene aquí
    }
    println(s"== Estado: $estado")
  }
}
