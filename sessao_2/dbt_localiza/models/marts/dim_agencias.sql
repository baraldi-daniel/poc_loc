select agencia_id, nome as agencia, cidade, uf, regiao, tipo, latitude, longitude
from {{ source('lakehouse', 'ref_agencias') }}
