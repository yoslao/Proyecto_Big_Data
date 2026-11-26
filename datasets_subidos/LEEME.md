# Carpeta de carga de datasets

Copie aquí los 3 archivos CSV **tal como los descargó** (sin abrirlos ni guardarlos con Excel):

- `elnino.csv` → Dataset 1 (boyas TAO 1980-1998)
- `ERSST_Brazil.csv` → Dataset 2 (extracto Kaggle Brasil)
- `ERSST_South_America.csv` → Dataset 2 (extracto Kaggle Sudamérica)

El pipeline los clasifica por nombre, los copia byte a byte a `data/raw/` (zona cruda inmutable)
y verifica su SHA-256. Los NetCDF de ERSST global no van aquí: se descargan solos desde NOAA NCEI.
