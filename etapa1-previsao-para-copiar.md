# Etapa 1 — previsão à mão (antes dos modos de teste)

**Matrícula:** 20231094040020  
**Conferência:** C124

Use esta folha como roteiro para escrever à mão no papel solicitado. A fotografia da folha física deve ser feita por você.

## Parâmetros individuais

- Corrida/travas: 4 threads × 370.000 incrementos = **1.480.000** incrementos esperados.
- Reservas: 4 clientes, 97 vagas.
- Buffer: 6 posições; 2 produtores × 5.500 itens; 3 consumidores; soma esperada: 2 × (5.500 × 5.501 / 2) = **30.255.500**.
- Impasse: 5 contas, saldo inicial 1.100 cada; 50.000 transferências por thread.
- Processos: 7.400 itens; buffer de 6 posições; soma esperada: 7.400 × 7.401 / 2 = **27.383.700**.

## A. Corrida

1. O valor correto é 1.480.000. Como cada incremento só lê, soma 1 e grava, atualizações simultâneas podem se sobrescrever; espero um total menor ou igual ao correto, nunca maior.
2. Interleaving com contador inicialmente 10:

| Passo | Thread | Ação | Contador na memória |
|---|---|---|---:|
| 1 | T1 | lê 10 | 10 |
| 2 | T2 | lê 10 | 10 |
| 3 | T1 | calcula 10 + 1 = 11 | 10 |
| 4 | T2 | calcula 10 + 1 = 11 | 10 |
| 5 | T1 | grava 11 | 11 |
| 6 | T2 | grava 11 | 11 |

Um incremento se perdeu. Região crítica: `contador++`.
3. Espero valores diferentes entre execuções, pois a intercalação das threads muda.

## B. Proteções

Espero valor correto com `pthread_mutex` e incremento atômico. Espero que a variável de trava simples possa falhar: ler `trava == 0` e escrever `1` não é uma operação atômica. Previsão de velocidade, a confirmar: sem proteção, atômica, mutex, variável de trava (spin). Prevejo menos custo sem sincronização; atômica faz uma operação indivisível; mutex acrescenta lock/unlock; spin pode desperdiçar CPU e nem garante exclusão. O ranking pode variar por escalonamento/CPU.

## C. Reservas

Total correto: 97 reservas e zero vagas restantes. Distribuição por cliente pode variar.

Interleaving que explica o defeito original, com uma vaga:

| Passo | Cliente | Ação | Vagas |
|---|---|---|---:|
| 1 | C1 | consulta fora do mutex: vê 1 | 1 |
| 2 | C2 | consulta fora do mutex: vê 1 | 1 |
| 3 | C1 | entra no mutex e decrementa | 0 |
| 4 | C2 | entra depois e decrementa mesmo assim | -1 |

A consulta e o decremento precisam pertencer à mesma seção crítica.

## D. Buffer

Valores iniciais: `vazios = 6` (seis posições livres), `cheios = 0` (nenhum item pronto), `mutex = 1` (buffer livre). Soma esperada: 30.255.500. Sem consumidor, o produtor coloca seis itens e bloqueia no próximo `sem_wait(vazios)`.

## E. Impasse

Cada T_i segura a conta i e espera a conta (i+1) mod 5. No grafo de alocação, desenhe threads como círculos e contas como quadrados: seta de posse C_i → T_i, seta de espera T_i → C_(i+1). O ciclo previsto é:

**C0 → T0 → C1 → T1 → C2 → T2 → C3 → T3 → C4 → T4 → C0**

Há exclusão mútua (uma thread por mutex/conta), posse e espera (segura origem enquanto espera destino), não preempção (mutex não é retirado à força) e espera circular (ciclo acima). Regra segura: todas as threads travam primeiro a conta de menor número e depois a de maior número; isso elimina a espera circular. Com garçom permitindo no máximo N−1 threads concorrentes, uma conta fica livre para uma thread completar e liberar as demais.

## F. Processos

Soma esperada: 7.400 × 7.401 / 2 = 27.383.700. `fork()` copia o espaço de endereçamento privado (por exemplo, uma variável global comum e um semáforo global privado, com semântica copy-on-write); a região `mmap(..., MAP_SHARED, ...)` continua compartilhada. Os três `sem_t` devem residir na região compartilhada; `pshared = 1` sozinho não torna compartilhada a memória que contém o semáforo. No original, espero o produtor bloquear depois de preencher seis posições, enquanto o consumidor não recebe os posts no seu semáforo privado.
