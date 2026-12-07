# Campanha do Cluster Store (TP3, A1, F2)

## Por rodada

| rodada | pedidos | committed | unknown | reenvios | latencia_p50_ms | latencia_p95_ms | sem_atender_ms | recuperacao_ms | promocao_ms | sync_ms | repeticoes_de_efeito | perdidos_do_estado_recuperado | convergiu | contador_recuperado |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| logs/campaign/backup_crash/1 | 210 | 210 | 0 | 0 | 3.5 | 6.1 | 423 | 384 | - | - | 0 | 0 | sim | 210 |
| logs/campaign/backup_crash/2 | 210 | 210 | 0 | 0 | 3.6 | 6.1 | 279 | 202 | - | - | 0 | 0 | sim | 210 |
| logs/campaign/backup_crash/3 | 210 | 210 | 0 | 0 | 3.5 | 5.6 | 330 | 266 | - | - | 0 | 0 | sim | 210 |
| logs/campaign/backup_crash_all/1 | 210 | 177 | 33 | 0 | 3.3 | 5.7 | 5384 | 5329 | - | - | 0 | 0 | sim | 178 |
| logs/campaign/backup_crash_all/2 | 210 | 177 | 33 | 0 | 3.5 | 5.7 | 5398 | 5307 | - | - | 0 | 0 | sim | 178 |
| logs/campaign/backup_crash_all/3 | 210 | 176 | 34 | 0 | 3.4 | 5.8 | 5408 | 5327 | - | - | 0 | 0 | sim | 177 |
| logs/campaign/during_propagation/1 | 210 | 210 | 0 | 7 | 3.5 | 6.2 | 4363 | 8044 | 3186 | 623 | 0 | 0 | sim | 210 |
| logs/campaign/during_propagation/2 | 210 | 210 | 0 | 7 | 3.5 | 6.3 | 4305 | 8041 | 3242 | 626 | 0 | 0 | sim | 210 |
| logs/campaign/during_propagation/3 | 210 | 210 | 0 | 9 | 3.5 | 6.0 | 4448 | 8172 | 3220 | 619 | 0 | 0 | sim | 210 |
| logs/campaign/idle/1 | 210 | 210 | 0 | 9 | 3.4 | 6.0 | 4364 | 4287 | 3131 | 595 | 0 | 0 | sim | 210 |
| logs/campaign/idle/2 | 210 | 210 | 0 | 9 | 3.4 | 6.2 | 4353 | 4330 | 3118 | 602 | 0 | 0 | sim | 210 |
| logs/campaign/idle/3 | 210 | 210 | 0 | 9 | 3.4 | 6.3 | 4350 | 4279 | 3135 | 609 | 0 | 0 | sim | 210 |
| logs/campaign/normal/1 | 210 | 210 | 0 | 0 | 3.0 | 5.6 | - | - | - | - | 0 | 0 | sim | 210 |
| logs/campaign/normal/2 | 210 | 210 | 0 | 0 | 3.7 | 6.0 | - | - | - | - | 0 | 0 | sim | 210 |
| logs/campaign/normal/3 | 210 | 210 | 0 | 0 | 3.7 | 5.9 | - | - | - | - | 0 | 0 | sim | 210 |
| logs/campaign/received_unconfirmed/1 | 210 | 210 | 0 | 9 | 3.5 | 6.0 | 4382 | 4048 | 3143 | 608 | 0 | 0 | sim | 210 |
| logs/campaign/received_unconfirmed/2 | 210 | 210 | 0 | 9 | 3.5 | 6.7 | 4437 | 4138 | 3220 | 603 | 0 | 0 | sim | 210 |
| logs/campaign/received_unconfirmed/3 | 210 | 210 | 0 | 9 | 3.4 | 6.4 | 4474 | 4110 | 3188 | 613 | 0 | 0 | sim | 210 |

## Agregado por cenario (mediana dos tempos; soma dos contadores)

| cenario | reps | pedidos | committed | unknown | reenvios | latencia_p50_ms | latencia_p95_ms | sem_atender_ms | recuperacao_ms | promocao_ms | sync_ms | repeticoes_de_efeito | perdidos_do_estado_recuperado | convergiu | contador_recuperado |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| backup_crash | 3 | 630 | 630 | 0 | 0 | 4 | 6 | 330 | 266 | - | - | 0 | 0 | sim | 210 |
| backup_crash_all | 3 | 630 | 530 | 100 | 0 | 3 | 6 | 5398 | 5327 | - | - | 0 | 0 | sim | 178 |
| during_propagation | 3 | 630 | 630 | 0 | 23 | 4 | 6 | 4363 | 8044 | 3220 | 623 | 0 | 0 | sim | 210 |
| idle | 3 | 630 | 630 | 0 | 27 | 3 | 6 | 4353 | 4287 | 3131 | 602 | 0 | 0 | sim | 210 |
| normal | 3 | 630 | 630 | 0 | 0 | 4 | 6 | - | - | - | - | 0 | 0 | sim | 210 |
| received_unconfirmed | 3 | 630 | 630 | 0 | 27 | 4 | 6 | 4437 | 4110 | 3188 | 608 | 0 | 0 | sim | 210 |
