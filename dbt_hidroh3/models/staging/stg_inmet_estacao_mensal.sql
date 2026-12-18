-- Séries mensais consolidadas das estações automáticas INMET (completude >= 80%, SPI-1/3m, PNP)

select *
from read_parquet('../data/silver/silver_inmet_estacao_mensal.parquet')
