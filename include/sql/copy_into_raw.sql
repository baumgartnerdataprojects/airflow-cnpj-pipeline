-- Loads the CSVs extracted by the `extract_and_stage` task into raw landing
-- tables. Run once per file group, parameterized by reference_month
-- (injected by the calling task as a Snowflake session variable).

use warehouse loading_wh;
use database cnpj_analytics;
use schema raw_cnpj;

copy into raw_cnpj.estabelecimentos
from @raw_cnpj.local_stage/&{reference_month}/Estabelecimentos
file_format = (type = 'csv', field_delimiter = ';', encoding = 'ISO-8859-1')
on_error = 'continue';

copy into raw_cnpj.empresas
from @raw_cnpj.local_stage/&{reference_month}/Empresas
file_format = (type = 'csv', field_delimiter = ';', encoding = 'ISO-8859-1')
on_error = 'continue';

copy into raw_cnpj.socios
from @raw_cnpj.local_stage/&{reference_month}/Socios
file_format = (type = 'csv', field_delimiter = ';', encoding = 'ISO-8859-1')
on_error = 'continue';

copy into raw_cnpj.simples
from @raw_cnpj.local_stage/&{reference_month}/Simples
file_format = (type = 'csv', field_delimiter = ';', encoding = 'ISO-8859-1')
on_error = 'continue';
