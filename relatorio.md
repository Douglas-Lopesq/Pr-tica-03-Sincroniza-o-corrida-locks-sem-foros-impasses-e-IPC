# Relatório — Prática 3: sincronização

**Matrícula:** 20231094040020 · **Conferência:** C124 · **Ambiente:** so-ifrn, 4 CPUs.  
**Parâmetros:** corrida/travas 4×370.000; reservas 4 clientes/97 vagas; buffer 6 posições, 2×5.500 itens, 3 consumidores; impasse 5 contas/saldo 1.100/50.000 transferências por thread; processos 7.400 itens.

## Etapa 2 — previsão × resultado original

| Modo | Previsão | Resultado |
|---|---|---|
| Corrida | 1.480.000; variável, não acima no modelo de interleavings | 922.279; 1.090.886; 408.739. |
| Travas | Mutex e atômica corretas; trava simples não confiável. Previ ordem: sem proteção, atômica, mutex, trava simples. | Na ordem do programa: nenhum 751.554; trava simples 1.453.792; mutex 1.480.000 (69,2 ms); atômica 1.480.000 (28,8 ms). Ordem medida: nenhum, trava simples, atômica, mutex. |
| Reservas | 97 reservas, zero vagas | 98/−1; 98/−1; 99/−2 (reservas/vagas). |
| Buffer | `vazios=6`, `cheios=0`, `mutex=1`; soma 30.255.500 | `cheios` iniciava em 6; 4.771 leituras vazias, 4.767 sobrescritas, 4 itens restantes; soma 17.191.812. |
| Impasse | Ciclo T0→T1→T2→T3→T4→T0 | Ciclo previsto apareceu. |
| Processos | Soma 27.383.700; produtor para em 6, consumidor recebe 0 | Produziu 6, consumiu 0. |

## Etapa 3 — defeitos, conceitos e prova

| Defeito / conceito | Original → corrigido | Prova |
|---|---|---|
| Reservas: consulta e decremento são uma única seção crítica | Consulta antes do lock e `vagas--` dentro ([original, linhas 255–260](sinc-original.c#L255-L260)); lock antes da consulta até o decremento ([corrigido, linhas 255–263](sinc.c#L255-L263)). | Original: 98/99 reservas; corrigido: 97 e zero vagas nas três execuções. TSan: corrida em `vagas`, leitura ([linha 255](sinc-original.c#L255))/escrita ([linha 258](sinc-original.c#L258)); corrigido sem alerta. |
| Buffer: semáforo de itens prontos começa em zero | `cheios=tam_buf` ([original, linhas 352–354](sinc-original.c#L352-L354)) → `cheios=0` ([corrigido, linhas 355–357](sinc.c#L355-L357)). | Original: 4.771 vazias/4.767 sobrescritos; corrigido: zero/zero e soma 30.255. |
| Impasse: ordem global de aquisição remove espera circular | Origem antes de destino ([original, linhas 416–420](sinc-original.c#L416-L420)) → menor conta antes da maior ([corrigido, linhas 419–423](sinc.c#L419-L423)). | Corrigido: 250.000 transferências; cinco saldos de 1.100. |
| IPC: dados e semáforos precisam estar compartilhados | Semáforos globais fora do `mmap` ([original, linhas 500–508](sinc-original.c#L500-L508), [527–530](sinc-original.c#L527-L530)) → semáforos dentro de `Compart` em `MAP_SHARED` ([corrigido, linhas 502–509](sinc.c#L502-L509), [529–532](sinc.c#L529-L532)). | Original 6/0; corrigido 7.400/7.400 e soma 27.383.700. |

## Respostas e evidências

1. Nas cinco corridas extras: **745.005, 1.206.663, 1.129.780, 876.216, 764.166**; perdas **734.995, 273.337, 350.220, 603.784, 715.834**. `contador++` lê, soma e grava; interleavings sobrescrevem gravações. No modelo esperado, perde incrementos, não os cria (embora uma data race em C seja comportamento indefinido).
2. A trava simples falha porque testar e marcar não são atômicos. Mutex/atômica: com 4 threads **95,8/25,9 ms**; com 1 thread **13,0/3,7 ms**. O mutex tem custo de lock/unlock e sincronização mais alto; a operação atômica é um read-modify-write direto. Todas deram o contador esperado nos testes de travas corretas.
3. Reservas originais excederam em 1, 1 e 2: TSan apontou a leitura/escrita concorrente de `vagas` ([leitura](sinc-original.c#L255)/[escrita](sinc-original.c#L258)). Só proteger o decremento não protege a decisão baseada na consulta anterior.
4. `cheios=6` anunciava falsamente seis itens prontos. Os números de leituras vazias/sobrescritas foram 4.771/4.767; corrigido, ambos zero.
5. Grafo (posse C_i→T_i; espera T_i→C_(i+1)): **C0→T0→C1→T1→C2→T2→C3→T3→C4→T4→C0**. PID 141, TIDs 142–146: estado S, 0,0% CPU, `futex_do_wait`; thread principal em `hrtimer_nanosleep`. A ordem crescente elimina espera circular.
6. Produtor original parou em **6** itens (capacidade do buffer) e consumidor recebeu **0**. PIDs 190/191 tinham o mesmo mapeamento `/dev/shm/sinc_20231094040020`, endereço `7ad8d62c2000-7ad8d62c3000`: `MAP_SHARED` é herdado pelo `fork`; variáveis globais privadas são cópias copy-on-write, então os semáforos globais não eram compartilhados. Após o timeout, o objeto saiu de `/dev/shm`.

TSan PIE falhou com `unexpected memory mapping`; `setarch -R` foi bloqueado (`Operation not permitted`). A compilação não-PIE (`-fno-pie -no-pie`) funcionou: o original alertou e o corrigido terminou sem alertas. Tempos são desta execução e podem variar.
