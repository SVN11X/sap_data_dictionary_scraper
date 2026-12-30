[Read this page in English](README.en.md)

# SAP Data Dictionary Scraper

Una lista descargable de las tablas que usan los programas de SAP, con las columnas de cada una.

**[Abrir la página](https://svn11x.github.io/sap_data_dictionary_scraper/)**

![La página del proyecto con la fecha de la última extracción y 113.093 tablas y 1.341.219 campos.](docs/images/dashboard.es.svg)

## La idea en un minuto

Te piden un informe con datos de SAP y no sabes en qué tabla está cada dato. Buscarlo página por página es lento.

Con este proyecto:

1. **🌐 Abre** la página.
2. **⬇️ Descarga** la lista de tablas o la de campos.
3. **🔎 Busca** en el archivo el nombre o la descripción que necesitas.

## Palabras que vas a encontrar

| Palabra | Qué significa |
| --- | --- |
| SAP | Una empresa que hace programas de gestión para otras empresas. |
| Tabla | Un conjunto de datos ordenado en filas y columnas. |
| Campo | Una columna de una tabla. |
| Scraper | Un programa que lee páginas web y guarda sus datos. |
| CSV | Un archivo de texto con filas y columnas, que abren las hojas de cálculo. |

## Inicio rápido

Para usar los datos no instalas nada. [Abre la página](https://svn11x.github.io/sap_data_dictionary_scraper/), baja hasta las descargas y elige un formato. La lista de campos tiene más filas de las que caben en una hoja de Excel. Los archivos `.gz` están comprimidos y hay que descomprimirlos.

Para ejecutar el programa en tu equipo necesitas [Git](https://git-scm.com/downloads) y [Python](https://www.python.org/downloads/) 3.11. Escribe esto en una terminal, la ventana donde se dan órdenes con texto:

```bash
git clone https://github.com/SVN11X/sap_data_dictionary_scraper
cd sap_data_dictionary_scraper
pip install -r requirements.txt
python scripts/scraper.py --max-tables 100 --delay 2
```

El programa consulta el sitio de origen y actualiza los archivos de la carpeta `data`. Con `--max-tables` pides como máximo 100 tablas pendientes.

## Un paso más: qué pasa por dentro

![Un programa en Python lee un sitio público, guarda los datos en archivos y una página los ofrece para descargar.](docs/images/how-it-works.es.svg)

Un programa en Python lee [sapdatasheet.org](https://www.sapdatasheet.org/abap/tabl/), un sitio comunitario que no es de SAP. Guarda las tablas y sus campos en archivos comprimidos. GitHub Actions, el servicio de GitHub que ejecuta tareas solo, lo repite cada domingo. La página muestra esos archivos.

## Para profundizar

| Si quieres | Lee |
| --- | --- |
| Ver las columnas de cada archivo, las opciones y cómo publicar tu copia | [Referencia](docs/reference.md) |

## Contribuir

Abre una tarea en la pestaña Issues del repositorio y explica el cambio que propones.

## Licencia

Todavía no se eligió una licencia, así que los derechos quedan con el autor. El proyecto es para uso educativo e interno. Los datos son propiedad de SAP SE, y este proyecto no es un producto oficial de SAP.
