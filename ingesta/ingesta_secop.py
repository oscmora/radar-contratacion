"""Ingesta diaria de SECOP II (Nariño) a la capa bronce.

La fuente no trae una marca de agua confiable: más de la mitad de los contratos
llega sin `ultima_actualizacion`, y el publicador recarga el conjunto completo
cada día. Por eso se baja una FOTO COMPLETA (snapshot) del departamento por día;
los cambios se detectan después, en plata, comparando una foto con la anterior.
"""
import pathlib
import shutil
import urllib.parse
import urllib.request
from datetime import date

API = "https://www.datos.gov.co/resource/jbjy-vk9h.csv"
COLUMNAS = ",".join([
    "id_contrato", "proceso_de_compra", "nombre_entidad", "nit_entidad", "departamento",
    "ciudad", "orden", "sector", "tipo_de_contrato", "modalidad_de_contratacion",
    "justificacion_modalidad_de", "estado_contrato", "fecha_de_firma",
    "fecha_de_inicio_del_contrato", "fecha_de_fin_del_contrato", "tipodocproveedor",
    "documento_proveedor", "proveedor_adjudicado", "es_pyme", "valor_del_contrato",
    "valor_pagado", "dias_adicionados", "duraci_n_del_contrato", "objeto_del_contrato",
    "ultima_actualizacion",
])
DEPARTAMENTO = "Nariño"
POR_PAGINA = 20000
BRONCE = pathlib.Path("datos/bronce/secop")


def bajar_pagina(offset):
    params = {
        "$select": COLUMNAS,
        "$where": f"departamento='{DEPARTAMENTO}'",
        "$order": ":id",                  # orden fijo: las páginas no se cruzan ni se saltan filas
        "$limit": POR_PAGINA,
        "$offset": offset,
    }
    url = API + "?" + urllib.parse.urlencode(params)
    with urllib.request.urlopen(url, timeout=300) as respuesta:
        return respuesta.read().decode("utf-8")


def main():
    final = BRONCE / f"carga={date.today()}"
    # Spark ignora las carpetas que empiezan con «_» (si no llevan «=»): si la descarga
    # se corta, la carga a medias nunca se lee como si fuera una foto.
    temporal = BRONCE / f"_en_curso_{date.today()}"
    shutil.rmtree(temporal, ignore_errors=True)
    temporal.mkdir(parents=True)

    offset, total = 0, 0
    while True:
        texto = bajar_pagina(offset)
        # cada página trae una línea de títulos; si no hay nada más, se acabó
        if texto.count("\n") <= 1:
            break
        pagina = offset // POR_PAGINA + 1
        (temporal / f"parte-{pagina:04d}.csv").write_text(texto, encoding="utf-8")
        print(f"  página {pagina} guardada")
        offset += POR_PAGINA
        total += 1

    # Solo cuando TODO bajó bien, la carga temporal pasa a ser la del día.
    # Si se corre dos veces el mismo día, la segunda reemplaza a la primera (idempotente).
    shutil.rmtree(final, ignore_errors=True)
    temporal.rename(final)
    print(f"== Foto del día lista: {final} ({total} páginas)")


if __name__ == "__main__":
    main()