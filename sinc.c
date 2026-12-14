/*
 * sinc.c — condição de corrida, locks, semáforos e deadlock (Prática 3)
 *
 * Compilar:  gcc -Wall -Wextra -O2 -pthread -o sinc sinc.c
 *
 * Uso:       ./sinc                         lista os comandos
 *            ./sinc MATRICULA               mostra os SEUS parâmetros
 *            ./sinc MATRICULA corrida       threads incrementam um contador, sem proteção
 *            ./sinc MATRICULA travas        o mesmo contador com 4 proteções diferentes
 *            ./sinc MATRICULA reservas      clientes disputam as vagas de um evento
 *            ./sinc MATRICULA buffer        produtores e consumidores com semáforos
 *            ./sinc MATRICULA impasse       transferências entre contas com dois mutex
 *            ./sinc MATRICULA processos     produtor e consumidor em PROCESSOS separados,
 *                                           com memória compartilhada e semáforos
 *            ./sinc MATRICULA perguntas     sorteia as 2 perguntas do seu vídeo
 *            ./sinc MATRICULA desafio       sorteia o desafio do vídeo
 *
 * Opções:    --threads=N    (corrida, travas) número de threads
 *            --vezes=N      (corrida, travas) incrementos por thread
 *            --clientes=N   (reservas) número de clientes (threads)
 *            --vagas=N      (reservas) vagas do evento
 *            --buffer=N     (buffer) posições do buffer
 *            --itens=N      (buffer) itens de cada produtor
 *            --trava-primeiro  (buffer) o produtor pega o mutex ANTES de esperar vaga
 *            --contas=N     (impasse) número de contas (uma thread por conta)
 *            --garcom       (impasse) no máximo N-1 threads tentam transferir ao mesmo tempo
 *            --mensagens=N  (processos) itens que o processo produtor envia
 *            --espera=S     (buffer, impasse, processos) segundos sem progresso até declarar impasse
 */
#define _GNU_SOURCE
#include <errno.h>
#include <pthread.h>
#include <sched.h>
#include <semaphore.h>
#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <fcntl.h>
#include <signal.h>
#include <sys/mman.h>
#include <sys/syscall.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>

/* ---------- parâmetros individuais, gerados a partir da matrícula ---------- */

static unsigned long long semente;

static unsigned long long hash_matricula(const char *m) {
    unsigned long long h = 1469598103934665603ULL;          /* FNV-1a 64 bits */
    for (; *m; m++) { h ^= (unsigned char)*m; h *= 1099511628211ULL; }
    return h;
}

static int sorteia(int min, int max) {                      /* xorshift64 */
    semente ^= semente << 13; semente ^= semente >> 7; semente ^= semente << 17;
    return min + (int)(semente % (unsigned long long)(max - min + 1));
}

typedef struct {
    int threads;      /* corrida e travas: quantas threads                    */
    long vezes;       /* corrida e travas: incrementos de cada thread         */
    int clientes;     /* reservas: quantos clientes (threads)                 */
    int vagas;        /* reservas: vagas do evento                            */
    int buffer;       /* buffer: posições                                     */
    int produtores;   /* buffer: threads produtoras                           */
    int consumidores; /* buffer: threads consumidoras                         */
    int itens;        /* buffer: itens de cada produtor                       */
    int contas;       /* impasse: contas (e threads)                          */
    int saldo;        /* impasse: saldo inicial de cada conta                 */
    int transf;       /* impasse: transferências de cada thread               */
    int mensagens;    /* processos: itens que o produtor envia               */
    unsigned conferencia;
} Param;

static Param gera_param(const char *mat) {
    Param p;
    unsigned long long h = hash_matricula(mat);
    semente = h ? h : 1;
    p.threads = sorteia(2, 4);
    p.vezes = (long)sorteia(20, 80) * 10000;
    p.clientes = sorteia(4, 8);
    p.vagas = sorteia(40, 160);
    p.buffer = sorteia(3, 8);
    p.produtores = sorteia(1, 3);
    p.consumidores = sorteia(1, 3);
    p.itens = sorteia(20, 60) * 100;
    p.contas = sorteia(3, 6);
    p.saldo = sorteia(10, 99) * 100;
    p.transf = sorteia(20, 60) * 1000;
    p.mensagens = sorteia(30, 90) * 100;
    p.conferencia = (unsigned)(h >> 48);
    return p;
}

/* ---------- opções ---------- */

static int op_threads = -1, op_clientes = -1, op_vagas = -1, op_buffer = -1, op_itens = -1;
static int op_contas = -1, op_espera = 3, op_garcom = 0, op_trava_primeiro = 0;
static long op_vezes = -1;
static int op_mensagens = -1;

static double agora(void) {
    struct timespec t;
    clock_gettime(CLOCK_MONOTONIC, &t);
    return t.tv_sec + t.tv_nsec / 1e9;
}

static void falha(const char *o_que, int e) { fprintf(stderr, "%s: %s\n", o_que, strerror(e)); exit(1); }

static int cpus_usaveis(void) {                /* CPUs em que este processo pode rodar */
    cpu_set_t c;
    if (sched_getaffinity(0, sizeof c, &c) < 0) return (int)sysconf(_SC_NPROCESSORS_ONLN);
    return CPU_COUNT(&c);
}

static void cria(pthread_t *t, void *(*f)(void *), void *arg) {
    int e = pthread_create(t, NULL, f, arg);
    if (e) falha("pthread_create", e);
}

static void aviso_cpus(void) {
    if (cpus_usaveis() < 2)
        printf("  aviso: este processo só pode usar 1 CPU (taskset, ou Docker com 1 CPU).\n");
}

/* ---------- vigia: declara impasse quando ninguém progride ---------- */

#define MAXT 16
static atomic_long progresso;                 /* soma 1 a cada operação concluída  */
static atomic_int terminadas;                 /* threads que já terminaram         */
static const char *volatile estado[MAXT];     /* o que cada thread está fazendo    */
static volatile int tid_linux[MAXT];          /* TID de cada thread (para /proc)   */
static void (*relatorio_extra)(int n);        /* detalhes do impasse, se houver    */

/* espera as n threads terminarem; se o progresso parar por op_espera s, relata e sai */
static void vigia(int n) {
    long visto = atomic_load(&progresso);
    double parado_desde = agora();
    while (atomic_load(&terminadas) < n) {
        usleep(10000);
        long p = atomic_load(&progresso);
        if (p != visto) { visto = p; parado_desde = agora(); continue; }
        if (agora() - parado_desde >= op_espera) {
            printf("\n*** IMPASSE: nenhuma operação concluída há %d s (pid %d) ***\n",
                   op_espera, (int)getpid());
            for (int i = 0; i < n; i++)
                printf("  thread %d (tid %d): %s\n", i, tid_linux[i],
                       estado[i] ? estado[i] : "terminou");
            if (relatorio_extra) relatorio_extra(n);
            fflush(stdout);
            _exit(3);
        }
    }
}

/* ---------- 1. corrida e 2. travas: contador compartilhado ---------- */

static volatile long contador;                       /* o contador compartilhado      */
static atomic_long contador_at;                      /* versão atômica                 */
static volatile int trava_simples = 0;               /* 0 = livre, 1 = ocupada         */
static pthread_mutex_t trava_m = PTHREAD_MUTEX_INITIALIZER;
static pthread_barrier_t largada;
static long vezes_cont;
static int tipo_trava;                               /* 0 nenhuma 1 simples 2 mutex 3 atômica */

static void *incrementa(void *arg) {
    (void)arg;
    pthread_barrier_wait(&largada);                  /* todas começam juntas */
    for (long i = 0; i < vezes_cont; i++) {
        switch (tipo_trava) {
        case 0:
            contador++;                              /* lê, soma 1, escreve */
            break;
        case 1:
            while (trava_simples == 1) { }           /* espera a trava ficar livre */
            trava_simples = 1;                       /* pega a trava               */
            contador++;
            trava_simples = 0;                       /* devolve                    */
            break;
        case 2:
            pthread_mutex_lock(&trava_m);
            contador++;
            pthread_mutex_unlock(&trava_m);
            break;
        default:
            atomic_fetch_add(&contador_at, 1);       /* uma operação indivisível  */
            break;
        }
    }
    return NULL;
}

static double roda_contador(int nt, long vezes, int tipo, long *final) {
    pthread_t t[MAXT];
    contador = 0;
    atomic_store(&contador_at, 0);
    vezes_cont = vezes;
    tipo_trava = tipo;
    pthread_barrier_init(&largada, NULL, (unsigned)nt);
    double t0 = agora();
    for (int i = 0; i < nt; i++) cria(&t[i], incrementa, NULL);
    for (int i = 0; i < nt; i++) pthread_join(t[i], NULL);
    double t1 = agora();
    pthread_barrier_destroy(&largada);
    *final = tipo == 3 ? atomic_load(&contador_at) : contador;
    return (t1 - t0) * 1000;
}

static int n_threads(const Param *p) {
    int n = op_threads > 0 ? op_threads : p->threads;
    return n > MAXT ? MAXT : n;
}

static void corrida(const Param *p) {
    int nt = n_threads(p);
    long vezes = op_vezes > 0 ? op_vezes : p->vezes;
    printf("\nSem proteção: %d thread(s) fazem %ld incrementos cada no mesmo contador.\n", nt, vezes);
    aviso_cpus();
    long final;
    double ms = roda_contador(nt, vezes, 0, &final);
    printf("  contador final = %ld   (%.1f ms)\n", final, ms);
}

static void travas(const Param *p) {
    static const char *nome[] = { "nenhuma", "variável de trava", "pthread_mutex", "atômica" };
    int nt = n_threads(p);
    long vezes = op_vezes > 0 ? op_vezes : p->vezes;
    printf("\n%d thread(s), %ld incrementos cada, com 4 proteções diferentes:\n", nt, vezes);
    aviso_cpus();
    printf("  %-18s %14s %10s\n", "proteção", "contador final", "tempo");
    for (int tipo = 0; tipo < 4; tipo++) {
        long final;
        double ms = roda_contador(nt, vezes, tipo, &final);
        printf("  %-18s %14ld %8.1f ms\n", nome[tipo], final, ms);
    }
}

/* ---------- 3. reservas: consultar e reservar ---------- */

static volatile int vagas;
static pthread_mutex_t trava_vagas = PTHREAD_MUTEX_INITIALIZER;
static int reservas_cli[MAXT];

static void confirma_pagamento(void) {             /* uns poucos microssegundos */
    for (volatile int i = 0; i < 3000; i++) { }
}

static void *cliente(void *arg) {
    int id = (int)(long)arg;
    pthread_barrier_wait(&largada);
    for (;;) {
        if (vagas <= 0) break;                       /* consulta: ainda há vaga? */
        confirma_pagamento();
        pthread_mutex_lock(&trava_vagas);
        vagas--;                                     /* reserva */
        reservas_cli[id]++;
        pthread_mutex_unlock(&trava_vagas);
    }
    return NULL;
}

static void reservas(const Param *p) {
    int nc = op_clientes > 0 ? op_clientes : p->clientes;
    if (nc > MAXT) nc = MAXT;
    int total_vagas = op_vagas > 0 ? op_vagas : p->vagas;
    pthread_t t[MAXT];
    vagas = total_vagas;
    memset(reservas_cli, 0, sizeof reservas_cli);
    printf("\n%d cliente(s) disputam %d vagas. Cada um reserva enquanto houver vaga.\n", nc, total_vagas);
    aviso_cpus();
    pthread_barrier_init(&largada, NULL, (unsigned)nc);
    for (int i = 0; i < nc; i++) cria(&t[i], cliente, (void *)(long)i);
    for (int i = 0; i < nc; i++) pthread_join(t[i], NULL);
    pthread_barrier_destroy(&largada);
    int soma = 0;
    printf("  reservas por cliente:");
    for (int i = 0; i < nc; i++) { printf(" %d", reservas_cli[i]); soma += reservas_cli[i]; }
    printf("\n  reservas emitidas = %d   vagas restantes = %d\n", soma, vagas);
}

/* ---------- 4. buffer: produtor-consumidor com três semáforos ---------- */

static int *buf, *ocupado, tam_buf, pos_in, pos_out;
static sem_t vazios, cheios, mutex_buf;
static int itens_prod;
static long soma_consumida, vazias_lidas, sobrescritos;

typedef struct { int id; long quota; } ArgBuf;

static void *produtor(void *arg) {
    ArgBuf *a = arg;
    tid_linux[a->id] = (int)syscall(SYS_gettid);
    for (int k = 1; k <= itens_prod; k++) {
        if (op_trava_primeiro) {
            estado[a->id] = "produtor: esperando o mutex";
            sem_wait(&mutex_buf);
            estado[a->id] = "produtor: SEGURA o mutex e espera uma posição vazia";
            sem_wait(&vazios);
        } else {
            estado[a->id] = "produtor: esperando uma posição vazia";
            sem_wait(&vazios);                       /* 1º: há espaço?       */
            estado[a->id] = "produtor: esperando o mutex";
            sem_wait(&mutex_buf);                    /* 2º: tranca o buffer  */
        }
        if (ocupado[pos_in]) sobrescritos++;
        buf[pos_in] = k;
        ocupado[pos_in] = 1;
        pos_in = (pos_in + 1) % tam_buf;
        sem_post(&mutex_buf);
        sem_post(&cheios);                           /* avisa: há um item */
        atomic_fetch_add(&progresso, 1);
    }
    estado[a->id] = NULL;
    atomic_fetch_add(&terminadas, 1);
    return NULL;
}

static void *consumidor(void *arg) {
    ArgBuf *a = arg;
    tid_linux[a->id] = (int)syscall(SYS_gettid);
    for (long k = 0; k < a->quota; k++) {
        estado[a->id] = "consumidor: esperando um item";
        sem_wait(&cheios);
        estado[a->id] = "consumidor: esperando o mutex";
        sem_wait(&mutex_buf);
        if (!ocupado[pos_out]) vazias_lidas++;
        else soma_consumida += buf[pos_out];
        ocupado[pos_out] = 0;
        pos_out = (pos_out + 1) % tam_buf;
        sem_post(&mutex_buf);
        sem_post(&vazios);                           /* avisa: há uma posição livre */
        atomic_fetch_add(&progresso, 1);
        if ((k & 63) == 0) usleep(50);               /* o consumidor é um pouco mais lento */
    }
    estado[a->id] = NULL;
    atomic_fetch_add(&terminadas, 1);
    return NULL;
}

static void buffer_cmd(const Param *p) {
    tam_buf = op_buffer > 0 ? op_buffer : p->buffer;
    itens_prod = op_itens > 0 ? op_itens : p->itens;
    int np = p->produtores, nc = p->consumidores;
    long total = (long)np * itens_prod;
    buf = calloc((size_t)tam_buf, sizeof *buf);
    ocupado = calloc((size_t)tam_buf, sizeof *ocupado);
    if (!buf || !ocupado) falha("calloc", ENOMEM);

    sem_init(&vazios, 0, (unsigned)tam_buf);        /* posições livres           */
    sem_init(&cheios, 0, (unsigned)tam_buf);        /* itens prontos             */
    sem_init(&mutex_buf, 0, 1);                     /* semáforo binário (mutex)  */

    printf("\nBuffer de %d posições, %d produtor(es) com %d itens cada (valores 1, 2, ..., %d)\n"
           "e %d consumidor(es)%s.\n", tam_buf, np, itens_prod, itens_prod, nc,
           op_trava_primeiro ? "; o produtor pega o mutex ANTES de esperar vaga" : "");
    fflush(stdout);

    pthread_t t[MAXT];
    ArgBuf a[MAXT];
    int n = np + nc;
    for (int i = 0; i < np; i++) { a[i].id = i; a[i].quota = itens_prod; cria(&t[i], produtor, &a[i]); }
    for (int j = 0; j < nc; j++) {
        int i = np + j;
        a[i].id = i;
        a[i].quota = total / nc + (j < total % nc ? 1 : 0);
        cria(&t[i], consumidor, &a[i]);
    }
    double t0 = agora();
    vigia(n);
    for (int i = 0; i < n; i++) pthread_join(t[i], NULL);
    double t1 = agora();

    int sobraram = 0;
    for (int i = 0; i < tam_buf; i++) sobraram += ocupado[i];
    printf("  itens consumidos = %ld   soma dos valores consumidos = %ld   (%.1f ms)\n",
           total, soma_consumida, (t1 - t0) * 1000);
    printf("  posições vazias lidas = %ld   itens sobrescritos = %ld   itens que sobraram no buffer = %d\n",
           vazias_lidas, sobrescritos, sobraram);
}

/* ---------- 5. impasse: transferências entre contas ---------- */

static int ncontas;
static long saldo[MAXT];
static pthread_mutex_t trava_conta[MAXT];
static volatile int dono[MAXT];               /* thread que segura cada conta, -1 = livre */
static volatile int quer[MAXT];               /* conta que cada thread espera, -1 = nada   */
static sem_t garcom;
static int transf_por_thread;
static char texto_estado[MAXT][96];

static void pega(int th, int c) {
    quer[th] = c;
    pthread_mutex_lock(&trava_conta[c]);
    quer[th] = -1;
    dono[c] = th;
}

static void solta(int c) {
    dono[c] = -1;
    pthread_mutex_unlock(&trava_conta[c]);
}

static void *transferidor(void *arg) {
    int th = (int)(long)arg;
    int origem = th, destino = (th + 1) % ncontas;   /* thread i: conta i -> conta i+1 */
    tid_linux[th] = (int)syscall(SYS_gettid);
    snprintf(texto_estado[th], sizeof texto_estado[th], "transfere da conta %d para a conta %d", origem, destino);
    estado[th] = texto_estado[th];
    pthread_barrier_wait(&largada);
    for (int k = 0; k < transf_por_thread; k++) {
        if (op_garcom) sem_wait(&garcom);
        int primeira = origem;                                /* trava a conta de origem... */
        int segunda = destino;                                /* ...e depois a de destino   */
        pega(th, primeira);
        for (volatile int i = 0; i < 200; i++) { }           /* confere o saldo */
        pega(th, segunda);
        saldo[origem] -= 1;
        saldo[destino] += 1;
        solta(segunda);
        solta(primeira);
        if (op_garcom) sem_post(&garcom);
        atomic_fetch_add(&progresso, 1);
    }
    estado[th] = NULL;
    atomic_fetch_add(&terminadas, 1);
    return NULL;
}

static void grafo_impasse(int n) {
    printf("\n  Quem segura e quem espera:\n");
    for (int th = 0; th < n; th++) {
        printf("    thread %d segura:", th);
        int alguma = 0;
        for (int c = 0; c < ncontas; c++) if (dono[c] == th) { printf(" conta %d", c); alguma = 1; }
        if (!alguma) printf(" nada");
        if (quer[th] >= 0) printf("   espera: conta %d (com a thread %d)", quer[th], dono[quer[th]]);
        printf("\n");
    }
    /* procura um ciclo seguindo "thread espera conta que está com outra thread" */
    for (int ini = 0; ini < n; ini++) {
        int visit[MAXT] = { 0 }, th = ini, passos = 0;
        while (th >= 0 && !visit[th] && passos++ < n + 1) {
            visit[th] = 1;
            int c = quer[th];
            th = c >= 0 ? dono[c] : -1;
        }
        if (th == ini) {
            printf("\n  Ciclo de espera: ");
            int x = ini;
            do { printf("T%d -> ", x); x = dono[quer[x]]; } while (x != ini);
            printf("T%d\n", ini);
            return;
        }
    }
}

static void impasse(const Param *p) {
    ncontas = op_contas > 1 ? op_contas : p->contas;
    if (ncontas > MAXT) ncontas = MAXT;
    transf_por_thread = p->transf;
    for (int c = 0; c < ncontas; c++) {
        saldo[c] = p->saldo;
        dono[c] = -1;
        quer[c] = -1;
        pthread_mutex_init(&trava_conta[c], NULL);
    }
    if (op_garcom) sem_init(&garcom, 0, (unsigned)(ncontas - 1));
    relatorio_extra = grafo_impasse;

    printf("\n%d contas com saldo %d cada. A thread i transfere 1 da conta i para a conta i+1\n"
           "(a última, para a conta 0), %d vezes. Cada transferência trava as duas contas.%s\n",
           ncontas, p->saldo, transf_por_thread,
           op_garcom ? "\nGarçom: no máximo N-1 threads tentam transferir ao mesmo tempo." : "");
    aviso_cpus();
    fflush(stdout);

    pthread_t t[MAXT];
    pthread_barrier_init(&largada, NULL, (unsigned)ncontas);
    double t0 = agora();
    for (int i = 0; i < ncontas; i++) cria(&t[i], transferidor, (void *)(long)i);
    vigia(ncontas);
    for (int i = 0; i < ncontas; i++) pthread_join(t[i], NULL);
    double t1 = agora();

    long soma = 0;
    printf("  saldos finais:");
    for (int c = 0; c < ncontas; c++) { printf(" %ld", saldo[c]); soma += saldo[c]; }
    printf("\n  transferências = %ld   soma dos saldos = %ld   (%.1f ms)\n",
           atomic_load(&progresso), soma, (t1 - t0) * 1000);
}

/* ---------- 6. processos: produtor e consumidor em processos separados ---------- */

#define MAXB 16
typedef struct {
    int buf[MAXB];                /* o buffer circular                               */
    int in, out;
    long soma;                    /* o consumidor soma os valores que retira          */
    volatile long produzidos, consumidos;
    volatile int fase_prod, fase_cons;   /* o que cada processo está fazendo agora    */
} Compart;

static sem_t sem_vazios, sem_cheios, sem_mutex;   /* os três semáforos do modo processos */

static const char *FASE[] = { "rodando", "esperando uma posição vazia", "esperando um item",
                              "esperando o mutex", "terminou" };

static void processos(const Param *p, const char *mat) {
    int tam = op_buffer > 0 ? op_buffer : p->buffer;
    if (tam > MAXB) tam = MAXB;
    int m = op_mensagens > 0 ? op_mensagens : p->mensagens;
    char nome_shm[64];
    snprintf(nome_shm, sizeof nome_shm, "/sinc_%s", mat);

    int fd = shm_open(nome_shm, O_CREAT | O_RDWR, 0600);  /* aparece em /dev/shm */
    if (fd < 0) falha("shm_open", errno);
    if (ftruncate(fd, sizeof(Compart)) < 0) falha("ftruncate", errno);
    Compart *r = mmap(NULL, sizeof(Compart), PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
    if (r == MAP_FAILED) falha("mmap", errno);
    close(fd);
    memset(r, 0, sizeof *r);

    sem_t *vazios_p = &sem_vazios, *cheios_p = &sem_cheios, *mutex_p = &sem_mutex;
    sem_init(vazios_p, 1, (unsigned)tam);       /* 1 = semáforo entre processos */
    sem_init(cheios_p, 1, 0);
    sem_init(mutex_p, 1, 1);

    printf("\nProcessos: um produtor envia %d itens (1, 2, ..., %d) a um consumidor por um buffer\n"
           "de %d posições em memória compartilhada (/dev/shm%s).\n", m, m, tam, nome_shm);
    fflush(stdout);

    double t0 = agora();
    pid_t prod = fork();
    if (prod < 0) falha("fork", errno);
    if (prod == 0) {                                     /* ---------- produtor ---------- */
        for (int k = 1; k <= m; k++) {
            r->fase_prod = 1; sem_wait(vazios_p);
            r->fase_prod = 3; sem_wait(mutex_p);
            r->buf[r->in] = k;
            r->in = (r->in + 1) % tam;
            sem_post(mutex_p);
            sem_post(cheios_p);
            r->fase_prod = 0;
            r->produzidos++;
        }
        r->fase_prod = 4;
        _exit(0);
    }
    pid_t cons = fork();
    if (cons < 0) falha("fork", errno);
    if (cons == 0) {                                     /* ---------- consumidor ---------- */
        for (int k = 1; k <= m; k++) {
            r->fase_cons = 2; sem_wait(cheios_p);
            r->fase_cons = 3; sem_wait(mutex_p);
            r->soma += r->buf[r->out];
            r->out = (r->out + 1) % tam;
            sem_post(mutex_p);
            sem_post(vazios_p);
            r->fase_cons = 0;
            r->consumidos++;
        }
        r->fase_cons = 4;
        _exit(0);
    }
    printf("  produtor: pid %d   consumidor: pid %d   (o pai, pid %d, só espera)\n",
           (int)prod, (int)cons, (int)getpid());

    /* o pai espera os dois filhos; se ninguém progride por op_espera s, declara impasse */
    int vivos = 2;
    long visto = -1;
    double parado_desde = agora();
    while (vivos > 0) {
        usleep(10000);
        while (vivos > 0 && waitpid(-1, NULL, WNOHANG) > 0) vivos--;
        long prog = r->produzidos + r->consumidos;
        if (prog != visto) { visto = prog; parado_desde = agora(); continue; }
        if (vivos > 0 && agora() - parado_desde >= op_espera) {
            printf("\n*** IMPASSE: nenhum item andou há %d s ***\n", op_espera);
            printf("  produtor   (pid %d): %s   (produziu %ld)\n", (int)prod, FASE[r->fase_prod], r->produzidos);
            printf("  consumidor (pid %d): %s   (consumiu %ld)\n", (int)cons, FASE[r->fase_cons], r->consumidos);
            kill(prod, SIGKILL);
            kill(cons, SIGKILL);
            while (waitpid(-1, NULL, 0) > 0) { }
            shm_unlink(nome_shm);
            fflush(stdout);
            _exit(3);
        }
    }
    double t1 = agora();
    printf("  itens produzidos = %ld   consumidos = %ld   soma recebida pelo consumidor = %ld   (%.1f ms)\n",
           r->produzidos, r->consumidos, r->soma, (t1 - t0) * 1000);
    munmap(r, sizeof *r);
    shm_unlink(nome_shm);
}

/* ---------- perguntas e desafio do vídeo ---------- */

static const char *PERGUNTAS[] = {
    "Mostre no SEU código o laço do cliente no modo reservas. Onde estava a consulta "
    "'ainda há vaga?' no original e por que, mesmo com mutex, saíram mais reservas que vagas? "
    "Use os seus números.",
    "Mostre as chamadas sem_init do modo buffer. Qual valor inicial estava errado, o que ele "
    "significava e por que apareceram posições vazias lidas e itens sobrescritos?",
    "Mostre no SEU código onde a thread trava as duas contas no modo impasse. Com o ciclo "
    "que o programa imprimiu, explique o impasse e diga qual das quatro condições de Coffman "
    "a sua correção eliminou.",
    "Mostre onde ficam os semáforos do modo processos. Por que, no original, o produtor "
    "parou depois de encher o buffer e o consumidor nunca recebeu nada, se os dois usavam "
    "'o mesmo' semáforo? O que o fork() copia e o que ele compartilha?",
    "Mostre a linha do incremento no modo corrida. Diga o que ela faz em três etapas (ler, calcular, gravar) e use "
    "os seus resultados para explicar por que o valor final muda de uma execução para outra.",
    "Mostre a variável de trava no modo travas. Por que ela não garante exclusão mútua? "
    "Compare, com os seus tempos, o mutex e a versão atômica.",
    "Mostre o produtor no modo buffer. Por que ele espera uma posição vazia ANTES de pegar o "
    "mutex? O que aconteceria se invertesse a ordem?",
};
#define NPERG (int)(sizeof PERGUNTAS / sizeof PERGUNTAS[0])

static void perguntas(const char *mat) {
    unsigned long long h = hash_matricula(mat);
    int a = (int)(h % 4);                       /* uma sobre um dos quatro defeitos */
    int b = 4 + (int)((h / 7) % 3);             /* uma sobre os conceitos            */
    printf("\nPerguntas do seu vídeo (responda com o código aberto na tela, apontando as linhas):\n");
    printf("  %d) %s\n", a + 1, PERGUNTAS[a]);
    printf("  %d) %s\n", b + 1, PERGUNTAS[b]);
}

static void desafio(const Param *p) {
    struct timespec ts;
    clock_gettime(CLOCK_REALTIME, &ts);
    semente = ((unsigned long long)ts.tv_sec * 1000003ULL) ^ ((unsigned long long)ts.tv_nsec * 2654435761ULL)
              ^ ((unsigned long long)getpid() * 40503ULL) ^ 0x9E3779B97F4A7C15ULL;
    for (int i = 0; i < 8; i++) sorteia(0, 1);    /* mistura bem os bits antes de sortear */
    int tipo = sorteia(0, 6);
    printf("\nDESAFIO (diga sua previsão em voz alta ANTES de rodar o comando):\n  ");
    switch (tipo) {
    case 0: {
        int b = sorteia(2, 6);
        printf("O produtor vai pegar o mutex ANTES de esperar uma posição vazia, num buffer de %d\n"
               "  posições. Preveja: o programa termina ou entra em impasse? Se travar, quem segura\n"
               "  o quê?\n  Comando: ./sinc MATRICULA buffer --buffer=%d --trava-primeiro\n", b, b);
        break; }
    case 1:
        printf("Rode o modo impasse com o código ORIGINAL (guarde uma cópia dele) e o garçom ligado.\n"
               "  Preveja: ainda há impasse? Por quê?\n"
               "  Comando: ./sinc-original MATRICULA impasse --garcom\n");
        break;
    case 2:
        printf("Rode a corrida com todas as threads presas na MESMA CPU. Preveja: ainda se perdem\n"
               "  incrementos? Mais ou menos que com várias CPUs?\n"
               "  Comandos: ./sinc MATRICULA corrida   e depois   taskset -c 0 ./sinc MATRICULA corrida\n");
        break;
    case 3: {
        int v = sorteia(5, 40);
        printf("Rode as reservas com o código ORIGINAL, só 1 cliente e %d vagas. Preveja quantas\n"
               "  reservas saem e por quê.\n"
               "  Comando: ./sinc-original MATRICULA reservas --clientes=1 --vagas=%d\n", v, v);
        break; }
    case 4:
        printf("Rode o modo travas com uma thread só. Preveja: qual proteção fica mais lenta, e o\n"
               "  mutex custa mais ou menos do que custou com várias threads?\n"
               "  Comandos: ./sinc MATRICULA travas   e depois   ./sinc MATRICULA travas --threads=1\n");
        break;
    case 5: {
        int b = sorteia(1, 9);
        printf("Rode o modo processos com o código ORIGINAL e um buffer de %d posições. Preveja:\n"
               "  quantos itens o produtor consegue produzir antes de parar, e quantos o consumidor\n"
               "  recebe?\n  Comando: ./sinc-original MATRICULA processos --buffer=%d\n", b, b);
        break; }
    default: {
        int n = sorteia(2, 2 + p->contas);
        printf("Rode o modo impasse com o código ORIGINAL e %d contas. Preveja: há impasse? Se\n"
               "  houver, como fica o ciclo de espera?\n"
               "  Comando: ./sinc-original MATRICULA impasse --contas=%d\n", n, n);
        break; }
    }
}

/* ---------- principal ---------- */

static void uso(const char *prog) {
    printf("uso: %s MATRICULA [comando] [opções]\n\n"
           "comandos:\n"
           "  (nenhum)    mostra os seus parâmetros\n"
           "  corrida     threads incrementam um contador, sem proteção   (--threads=N --vezes=N)\n"
           "  travas      o mesmo contador com 4 proteções diferentes     (--threads=N --vezes=N)\n"
           "  reservas    clientes disputam as vagas de um evento         (--clientes=N --vagas=N)\n"
           "  buffer      produtores e consumidores com semáforos         (--buffer=N --itens=N\n"
           "                                                               --trava-primeiro --espera=S)\n"
           "  impasse     transferências entre contas com dois mutex      (--contas=N --garcom --espera=S)\n"
           "  processos   produtor e consumidor em processos separados    (--buffer=N --mensagens=N\n"
           "              (memória compartilhada + semáforos)              --espera=S)\n"
           "  perguntas   sorteia as 2 perguntas do seu vídeo\n"
           "  desafio     sorteia o desafio do vídeo (muda a cada execução)\n", prog);
}

static void cabecalho(const char *mat, const Param *p) {
    char host[64] = "?", quando[32];
    time_t t = time(NULL);
    gethostname(host, sizeof host);
    strftime(quando, sizeof quando, "%Y-%m-%d %H:%M:%S", localtime(&t));
    printf("matrícula %s · conferência %04X · execução %s · host %s · pid %d · CPUs %d\n",
           mat, p->conferencia, quando, host, (int)getpid(), cpus_usaveis());
}

static void mostra_param(const Param *p) {
    printf("\nSeus parâmetros:\n");
    printf("  corrida/travas : %d threads, %ld incrementos cada\n", p->threads, p->vezes);
    printf("  reservas       : %d clientes, %d vagas\n", p->clientes, p->vagas);
    printf("  buffer         : %d posições, %d produtor(es) com %d itens cada, %d consumidor(es)\n",
           p->buffer, p->produtores, p->itens, p->consumidores);
    printf("  impasse        : %d contas com saldo %d, %d transferências por thread\n",
           p->contas, p->saldo, p->transf);
    printf("  processos      : %d itens pelo buffer de %d posições, entre dois processos\n",
           p->mensagens, p->buffer);
}

int main(int argc, char **argv) {
    setvbuf(stdout, NULL, _IOLBF, 0);
    if (argc < 2 || argv[1][0] == '-') { uso(argv[0]); return 1; }
    const char *mat = argv[1];
    const char *cmd = "";
    for (int i = 2; i < argc; i++) {
        if (!strncmp(argv[i], "--threads=", 10)) op_threads = atoi(argv[i] + 10);
        else if (!strncmp(argv[i], "--vezes=", 8)) op_vezes = atol(argv[i] + 8);
        else if (!strncmp(argv[i], "--clientes=", 11)) op_clientes = atoi(argv[i] + 11);
        else if (!strncmp(argv[i], "--vagas=", 8)) op_vagas = atoi(argv[i] + 8);
        else if (!strncmp(argv[i], "--buffer=", 9)) op_buffer = atoi(argv[i] + 9);
        else if (!strncmp(argv[i], "--itens=", 8)) op_itens = atoi(argv[i] + 8);
        else if (!strncmp(argv[i], "--contas=", 9)) op_contas = atoi(argv[i] + 9);
        else if (!strncmp(argv[i], "--mensagens=", 12)) op_mensagens = atoi(argv[i] + 12);
        else if (!strncmp(argv[i], "--espera=", 9)) op_espera = atoi(argv[i] + 9);
        else if (!strcmp(argv[i], "--garcom")) op_garcom = 1;
        else if (!strcmp(argv[i], "--trava-primeiro")) op_trava_primeiro = 1;
        else if (argv[i][0] != '-') cmd = argv[i];
        else { fprintf(stderr, "opção desconhecida: %s\n\n", argv[i]); uso(argv[0]); return 1; }
    }
    if (op_espera < 1) op_espera = 1;

    Param p = gera_param(mat);
    cabecalho(mat, &p);

    if (!*cmd) { mostra_param(&p); printf("\n"); uso(argv[0]); return 0; }
    if (!strcmp(cmd, "corrida")) corrida(&p);
    else if (!strcmp(cmd, "travas")) travas(&p);
    else if (!strcmp(cmd, "reservas")) reservas(&p);
    else if (!strcmp(cmd, "buffer")) buffer_cmd(&p);
    else if (!strcmp(cmd, "impasse")) impasse(&p);
    else if (!strcmp(cmd, "processos")) processos(&p, mat);
    else if (!strcmp(cmd, "perguntas")) perguntas(mat);
    else if (!strcmp(cmd, "desafio")) desafio(&p);
    else { fprintf(stderr, "comando desconhecido: %s\n\n", cmd); uso(argv[0]); return 1; }
    return 0;
}
