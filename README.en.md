[Lee esta página en español](README.md)

# SAP Data Dictionary Scraper

A downloadable list of the tables that SAP programs use, with the columns of each one.

**[Open the page](https://svn11x.github.io/sap_data_dictionary_scraper/)**

![The page of the project, in Spanish, with the date of the last run and 113,093 tables and 1,341,219 fields.](docs/images/dashboard.en.svg)

## The idea in one minute

Someone asks you for a report with SAP data and you do not know which table holds each value. Searching page by page is slow.

With this project:

1. **🌐 Open** the page.
2. **⬇️ Download** the list of tables or the list of fields.
3. **🔎 Search** the file for the name or description you need.

## Words you will find

| Word | What it means |
| --- | --- |
| SAP | A company that makes management software for other companies. |
| Table | A set of data ordered in rows and columns. |
| Field | One column of a table. |
| Scraper | A program that reads web pages and saves their data. |
| CSV | A text file with rows and columns that spreadsheets open. |

## Quick start

To use the data you install nothing. [Open the page](https://svn11x.github.io/sap_data_dictionary_scraper/), go down to the downloads and pick a format. The list of fields has more rows than one Excel sheet can hold. The `.gz` files are compressed and you have to unpack them.

To run the program on your computer you need [Git](https://git-scm.com/downloads) and [Python](https://www.python.org/downloads/) 3.11. Type this in a terminal, the window where you give orders with text:

```bash
git clone https://github.com/SVN11X/sap_data_dictionary_scraper
cd sap_data_dictionary_scraper
pip install -r requirements.txt
python scripts/scraper.py --max-tables 100 --delay 2
```

The program reads the source site and updates the files in the `data` folder. With `--max-tables` you ask for at most 100 pending tables.

## One step further: what happens inside

![A Python program reads a public site, saves the data in files and a page offers them for download.](docs/images/how-it-works.en.svg)

A Python program reads [sapdatasheet.org](https://www.sapdatasheet.org/abap/tabl/), a community site that does not belong to SAP. It saves the tables and their fields in compressed files. GitHub Actions, the GitHub service that runs tasks by itself, repeats it every Sunday. The page shows those files.

## Go deeper

The document is in Spanish.

| If you want to | Read |
| --- | --- |
| See the columns of each file, the options and how to publish your copy | [Reference](docs/reference.md) |

## Contributing

Open a task in the Issues tab of the repository and explain the change you propose.

## License

No license was chosen yet, so the rights stay with the author. The project is for educational and internal use. The data belongs to SAP SE, and this project is not an official SAP product.
