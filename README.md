# Radar de contratación pública — Nariño

[![Pruebas](https://github.com/oscmora/radar-contratacion/actions/workflows/ci.yml/badge.svg)](https://github.com/oscmora/radar-contratacion/actions/workflows/ci.yml)

Pipeline de datos que descarga a diario los contratos públicos de **SECOP II** del departamento de
Nariño (Colombia), los limpia, protege los datos personales y calcula indicadores para que
veedurías, periodistas y ciudadanos sepan **qué revisar** entre decenas de miles de contratos.

**Tablero público:** https://oscmora.github.io/radar-contratacion/

> **Importante:** este proyecto calcula **alertas para revisar, no acusaciones**. Una alerta no
> significa que haya una irregularidad: muchos casos tienen una explicación legal. Ver
> [Cómo leer los indicadores](#cómo-leer-los-indicadores).

Stack: **Python** (ingesta) · **Apache Spark 3.5 con Scala 2.12** (transformación) · **Parquet** ·
arquitectura **medallion** (bronce → plata → oro).

## Hallazgo: la ley de garantías de 2026

La ley de garantías prohibió la contratación directa del **31 de enero al 21 de junio de 2026**
(cuatro meses antes de la elección presidencial y hasta la segunda vuelta). Contratos directos
firmados en Nariño:

| | Enero | Febrero a junio | Total del semestre |
|---|---:|---:|---:|
| 2025 (sin veda) | 2.503 | 5.666 | **8.169** |
| 2026 (con veda) | **6.602** | 166 | **6.768** |

- Enero de 2026 tuvo **2,6 veces** la contratación directa de enero de 2025, aunque enero siempre
  es un mes alto (arranca el año fiscal).
- En el semestre **no se contrató más**: la contratación de seis meses **se adelantó** a enero.
- El **30 de enero de 2026**, un día antes de la veda, se firmaron **829 contratos directos**;
  un día normal tiene unos 30.

Adelantar la contratación antes de la veda es legal. La pregunta que deja el dato es si un ritmo
así permite revisar bien cada contrato.

## Arquitectura

```
API de datos.gov.co (SoQL)
        │  ingesta/ingesta_secop.py      foto diaria completa de Nariño, paginada
        ▼
datos/bronce/secop/carga=AAAA-MM-DD/     CSV tal como llega (privado, nunca se publica)
        │  Frescura.scala                ¿la foto está completa y al día? si le faltan contratos, se detiene aquí
        │  BronceAPlata.scala            tipos, personas protegidas, alertas de calidad
        ▼
datos/plata/contratos/anio_mes=AAAA-MM/  Parquet particionado por mes
        │                    │
        │                    │  DetectarCambios.scala   foto de hoy vs. foto anterior
        │                    ▼
        │            datos/plata/cambios/carga=AAAA-MM-DD/   bitácora de cambios
        │  PlataAOro.scala · Concentracion.scala
        ▼
datos/oro/   % de contratación directa por entidad · ley de garantías mes a mes
             concentración de contratistas por entidad · contratos con valor atípico
        │  ExportarTablero.scala         solo datos agregados, sin personas
        ▼
docs/indicadores/*.json  ──►  docs/index.html  ──►  GitHub Pages (tablero público)
```

## Decisiones técnicas

| Decisión | Por qué |
|---|---|
| **Foto diaria completa** en vez de carga incremental con marca de agua | El 55 % de los contratos llega sin `ultima_actualizacion` (también los de 2026) y el publicador recarga el conjunto completo cada día, así que no hay una columna confiable para traer solo lo nuevo. Los cambios se detectan después, comparando fotos. |
| **Escritura atómica** (carpeta `_en_curso_<fecha>` que se renombra al final) | Si la descarga se corta, no queda una foto a medias que parezca completa. Spark ignora las carpetas que empiezan con `_`, así que una carga cortada nunca se lee como foto. |
| **Revisión de frescura antes de plata** | Un pipeline puede terminar «bien» con datos viejos: el 6 de diciembre la fuente se recargó sin un solo contrato nuevo. Antes de plata se revisa que la foto sea de hoy, que la fuente traiga firmas recientes y que no falten contratos. Los datos viejos se publican con un aviso en el tablero; una foto con más del 1 % de contratos menos que la anterior detiene el pipeline (código de salida 1). |
| **Umbral sacado de los datos** | De 2024 a 2026, el hueco más largo sin contratos firmados en Nariño fue de 5 días (Semana Santa de 2026). Más de 5 días sin firmas nuevas es un aviso; un umbral inventado daría falsas alarmas en cada puente festivo. |
| **Idempotencia** (`carga=<fecha>` se reemplaza) | Correr la ingesta dos veces el mismo día da el mismo resultado, sin duplicados. |
| **`multiLine`** al leer el CSV | Hay objetos de contrato con saltos de línea dentro del texto: leído línea por línea, una muestra de 5.000 contratos daba 6.354 filas. |
| **Minimización de datos** | La fuente trae unas 90 columnas, incluido el número de cuenta bancaria del contratista. Solo se piden las 25 necesarias. |
| **Personas protegidas** | El documento de las personas naturales se reemplaza por `SHA-256(sal + documento)`, con una sal secreta en una variable de entorno, y su nombre no se guarda en plata. Solo se conservan las personas jurídicas. |
| **«NIT» no siempre es empresa** | Un comerciante persona natural también tiene NIT, y es su cédula. Solo cuenta como persona jurídica un NIT de 9 dígitos que empieza en 8 o 9, una forma que ninguna cédula tiene. Así se protegieron 342 contratos que tenían el nombre de una persona a la vista. |
| **Dígito de verificación** | Unos contratos traen el NIT con el dígito de verificación y otros sin él: 74 empresas aparecían como dos contratistas distintos. Se quita antes de usar el NIT como llave. |
| **Alertas, no borrado** | Las filas raras pero válidas quedan en plata con una columna `alerta_calidad`; ninguna fila se pierde. |
| **La llave de la entidad es el NIT** | En la misma muestra hay 78 nombres para 75 NIT: nombres con tildes distintas, basura al final, una entidad con tres nombres. |
| **Valor atípico relativo a la entidad** | Un umbral fijo (1 billón) no atrapa un contrato de 155 mil millones mal digitado en una entidad que nunca contrata tanto. Primero se probó un *z-score* robusto (logaritmo y MAD) y marcaba 2.220 contratos, porque los valores tienen una cola larga legítima. Lo que sí separa es comparar el contrato más grande de cada entidad con el siguiente: los errores de ceros multiplican por 100 o 1.000, y los proyectos grandes reales de Nariño quedan por debajo de 20 veces. Los contratos marcados no se suman en los indicadores de oro y se publican aparte. |
| **Detección de cambios con huella** | `SHA-256` de toda la fila y un *full outer join* entre dos fotos: contratos nuevos, modificados (y qué cambió) y desaparecidos. |
| **Scala 2.12 + Spark 3.5** | Las mismas versiones de Amazon EMR 7, para poder llevarlo a la nube sin cambios. |

## Calidad de los datos (88.241 contratos de Nariño)

| Alerta | Contratos | Qué es |
|---|---:|---|
| Sin alertas | 74.562 (84,5 %) | |
| Ciudad sin definir | 10.511 | La entidad no registró ciudad. El 91 % es de 7 entidades que nunca la registran (ICBF Regional, Instituto Departamental de Salud, Concejo de Pasto, contralorías): no hay de dónde deducirla sin suponer, así que no se rellena |
| Duración ilegible | ~2.200 | «Dia(s)» sin número o «No definido» |
| Sin fecha de firma | ~1.600 | Se guardan en `anio_mes=sin-fecha` |
| Valor en cero | ~150 | Excluye comodatos y convenios, que son legítimamente gratuitos |
| Documento de menor de edad | 33 | Probable error de digitación |
| Valor desproporcionado | 1 | 1 billón de pesos o más: un apoyo logístico de 60 días registrado por 944 billones, 6.000 veces el siguiente contrato más grande |
| Valor atípico en su entidad | 3 | El contrato más grande de la entidad vale 20 veces o más que el siguiente (entidades con 20 contratos o más). Incluye el de 944 billones |

## Cómo leer los indicadores

**% de contratación directa por entidad.** Se calcula sobre el valor de los contratos firmados
desde el 1 de enero de 2024, sin contar la prestación de servicios, que la ley permite contratar
de forma directa, ni los contratos con valor atípico. Aun así, un porcentaje alto puede tener
explicación:

- Los **convenios entre entidades públicas** también son directos por ley.
- Los hospitales públicos (E.S.E.) y otras entidades contratan por **régimen especial**.
- La ley de garantías tiene **excepciones** (salud, emergencias, defensa, entre otras).

**Concentración de contratistas.** Para cada entidad, qué tanto del valor contratado se queda
en pocos contratistas. Se calcula desde el 1 de enero de 2024 (los gobiernos locales actuales),
sin prestación de servicios ni contratos con valor atípico, y solo para entidades con 20 contratos
o más (29 entidades).

- **HHI** (índice de Herfindahl-Hirschman): la suma de los cuadrados de la participación de cada
  contratista, en %. Un solo contratista con todo da 10.000; cien contratistas iguales dan 100.
- Niveles con los umbrales de las guías de fusiones horizontales de EE. UU. (2010): **baja** por
  debajo de 1.500, **moderada** de 1.500 a 2.500 y **alta** por encima de 2.500. Hoy: 20 baja,
  6 moderada y 3 alta.
- Junto al HHI van el % del mayor contratista, **cuántos contratos** tiene y si el mayor
  contratista es **otra entidad que también contrata en SECOP** (posible convenio entre entidades).
  Si es una persona natural, aparece como «Persona natural (protegida)».

Un HHI alto también puede salir de un dato mal registrado. Antes de la alerta de valor atípico,
el primer lugar era el SENA Regional Nariño (HHI 5.352), casi todo por un contrato de obra de 40 días
por 155 mil millones de pesos, 50 veces su siguiente contrato. Sin ese contrato su HHI es 233
(baja). Otras causas de un HHI alto son legítimas: entidades pequeñas con una sola obra grande en
el periodo, o proveedores únicos de un servicio.

**Contratos con valor atípico.** Se publican aparte, con su número para buscarlos en SECOP II, sin
el contratista ni el objeto del contrato (a veces trae nombres de personas). Pueden ser errores de
digitación o proyectos excepcionales: hay que revisarlos uno por uno.

Un indicador sirve para decidir **dónde mirar primero**, no para concluir.

## Uso responsable y legal

1. **Fuente y licencia.** Los datos son de *SECOP II – Contratos Electrónicos*, publicados por
   Colombia Compra Eficiente en [datos.gov.co](https://www.datos.gov.co/) con licencia
   [CC BY-SA 4.0](https://creativecommons.org/licenses/by-sa/4.0/). Cualquier dato derivado que
   se publique lleva la misma licencia y cita la fuente.
2. **Datos personales (Ley 1581 de 2012).** No se publican nombres ni documentos de personas
   naturales; solo se analizan de forma agregada o enmascarada.
3. **Alertas, no acusaciones.** Cada indicador documenta cómo se calcula y sus limitaciones.
4. **Solo la API oficial**, sin *scraping*.

**Este repositorio no contiene datos**: se descargan al correr la ingesta, y la carpeta `datos/`
está excluida de Git.

## Cómo correrlo

Requisitos: Java 17, sbt y Python 3 (probado en Ubuntu 24.04 sobre WSL2).

```bash
export RADAR_SAL="una frase secreta"   # la sal; nunca va en el código ni en Git

python3 ingesta/ingesta_secop.py        # foto del día → bronce
sbt "runMain radar.Frescura"            # ¿foto completa y al día? → docs/indicadores/frescura.json
sbt "runMain radar.BronceAPlata"        # bronce → plata
sbt "runMain radar.PlataAOro"           # indicadores
sbt "runMain radar.Concentracion"       # concentración de contratistas → oro
sbt "runMain radar.ExportarTablero"     # oro → docs/indicadores/*.json
sbt "runMain radar.DetectarCambios"     # desde la segunda foto: qué cambió

python3 -m http.server 8000 --directory docs   # ver el tablero en http://localhost:8000

sbt test                                # pruebas de las reglas de plata y de la frescura
```

Si se corren en un solo comando (`sbt "runMain radar.Frescura" "runMain radar.BronceAPlata" ...`) y la
foto no pasa la revisión, sbt se detiene ahí y plata, oro y el tablero se quedan con la foto anterior.

Las pruebas también corren solas en GitHub Actions en cada *push* y *pull request*.

`Explorar.scala` es el perfilado inicial que se hizo sobre una muestra de 5.000 contratos.

## Lo que sigue

- [x] Pruebas automáticas con ScalaTest y GitHub Actions
- [x] Concentración de contratistas por entidad
- [x] Monitoreo de frescura: avisar si la fuente deja de traer datos nuevos
- [x] Alerta de valor atípico relativa a cada entidad
- [x] Tablero público en GitHub Pages
- [ ] Llevarlo a AWS: S3, Glue Data Catalog, Athena y orquestación diaria
- [x] Ciudad faltante: se midió y se decidió no rellenarla (ver *Calidad de los datos*). Además, ningún indicador la usa

---

Fuente de los datos: SECOP II – Contratos Electrónicos, Agencia Nacional de Contratación Pública –
Colombia Compra Eficiente, vía datos.gov.co (CC BY-SA 4.0). El código está bajo licencia MIT.
