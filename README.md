    #include <stdio.h>
    #include <stdlib.h>
    #include <pthread.h>
    #include <semaphore.h>
    #include <unistd.h>
    #include <time.h>

    int NUM_PRODUCTORES;
    int NUM_CONSUMIDORES;
    int TAM_BUFFER;
    int NUM_DISPOSITIVOS;      
    long META_ITEMS;          

    int *buffer_circular = NULL; // arreglo buffer
    int in_idx = 0;              // la próxima posición para insertar
    int out_idx = 0;             // la próxima posición para extraer

    // semáforos para el buffer
    sem_t sem_vacios;  // cuenta espacios libres
    sem_t sem_llenos;  // cuenta elementos disponibles
    sem_t sem_mutex;   

    // dispositivos compartidos
    sem_t sem_dispositivos;

    // contadores globales 
    pthread_mutex_t mtx_cont = PTHREAD_MUTEX_INITIALIZER;
    long producidos = 0;   // cuántos ítems se han producido en total
    long consumidos = 0;   // cuántos ítems se han consumido en total

    int productores_terminaron = 0;

    static void dormir_un_poquito() {
    usleep(10000 + rand() % 90000);
    }

    // inserta un número en el buffer 
    static void buffer_insertar(int valor) {
    buffer_circular[in_idx] = valor;
    in_idx = (in_idx + 1) % TAM_BUFFER;
    }

    // extrae un número del buffer 
    static int buffer_extraer() {
    int val = buffer_circular[out_idx];
    out_idx = (out_idx + 1) % TAM_BUFFER;
    return val;
    }

    // Hilo Productor
    void* hilo_productor(void *arg) {
    long id = (long)arg;

    while (1) {
        pthread_mutex_lock(&mtx_cont);
        if (producidos >= META_ITEMS) {
            pthread_mutex_unlock(&mtx_cont);
            break; 
        }
        int dato = 1000 + (rand() % 9000);
        producidos++;
        long numero_producido = producidos;
        pthread_mutex_unlock(&mtx_cont);

        // Espero espacio en buffer
        sem_wait(&sem_vacios);
        // zona crítica del buffer
        sem_wait(&sem_mutex);
        buffer_insertar(dato);
        printf("[Prod %ld] produjo #%ld -> %d\n", id, numero_producido, dato);
        sem_post(&sem_mutex);
        // aviso que hay un elemento disponible
        sem_post(&sem_llenos);

        dormir_un_poquito();
    }

    printf("[Prod %ld] terminé.\n", id);
    return NULL;
    }

    // Hilo Consumidor
    void* hilo_consumidor(void *arg) {
    long id = (long)arg;

    while (1) {
        // Si ya consumimos, salir
        pthread_mutex_lock(&mtx_cont);
        if (consumidos >= META_ITEMS && productores_terminaron) {
            pthread_mutex_unlock(&mtx_cont);
            break;
        }
        pthread_mutex_unlock(&mtx_cont);

        // Espero un elemento disponible
        sem_wait(&sem_llenos);
        // zona crítica del buffer
        sem_wait(&sem_mutex);
        int valor = buffer_extraer();
        sem_post(&sem_mutex);
        // libero un espacio vacío
        sem_post(&sem_vacios);

        if (valor == -1) {
            printf("[Cons %ld] recibí señal de fin.\n", id);
            break;
        }

        sem_wait(&sem_dispositivos);
        pthread_mutex_lock(&mtx_cont);
        consumidos++;
        long numero_consumido = consumidos;
        pthread_mutex_unlock(&mtx_cont);

        printf("    [Cons %ld] usando disp. procesando #%ld <- %d\n",
               id, numero_consumido, valor);
        dormir_un_poquito();
        //Libera el dispositivo 
        sem_post(&sem_dispositivos);

        dormir_un_poquito();

    }

    printf("[Cons %ld] terminé.\n", id);
    return NULL;
    }

    int main(void) {
    srand((unsigned)time(NULL));

    //Leer parámetros del usuario
    printf("=== Simulacion Productor-Consumidor con Semaforos ===\n");
    printf("Ingrese numero de productores: ");
    scanf("%d", &NUM_PRODUCTORES);
    printf("Ingrese numero de consumidores: ");
    scanf("%d", &NUM_CONSUMIDORES);
    printf("Ingrese tamano del buffer (cola circular): ");
    scanf("%d", &TAM_BUFFER);
    printf("Ingrese numero de dispositivos disponibles: ");
    scanf("%d", &NUM_DISPOSITIVOS);
    printf("Ingrese TOTAL de elementos a procesar (meta): ");
    scanf("%ld", &META_ITEMS);

    if (NUM_PRODUCTORES <= 0) NUM_PRODUCTORES = 1;
    if (NUM_CONSUMIDORES <= 0) NUM_CONSUMIDORES = 1;
    if (TAM_BUFFER <= 0) TAM_BUFFER = 4;
    if (NUM_DISPOSITIVOS <= 0) NUM_DISPOSITIVOS = 1;
    if (META_ITEMS <= 0) {

        META_ITEMS = 50;
        printf("(Meta ajustada a %ld por defecto)\n", META_ITEMS);
    }

    //Reservar buffer e inicializar semáforos
    buffer_circular = (int*)malloc(sizeof(int) * TAM_BUFFER);
    if (!buffer_circular) {
        perror("malloc");
        return 1;
    }

    sem_init(&sem_vacios, 0, TAM_BUFFER);  // todos los espacios libres
    sem_init(&sem_llenos, 0, 0);           // nada para consumir al inicio
    sem_init(&sem_mutex, 0, 1);            // mutex tipo binario

    //dispositivos disponibles al mismo tiempo
    sem_init(&sem_dispositivos, 0, NUM_DISPOSITIVOS);

    //Crear hilos
    pthread_t *th_prod = (pthread_t*)malloc(sizeof(pthread_t)*NUM_PRODUCTORES);
    pthread_t *th_cons = (pthread_t*)malloc(sizeof(pthread_t)*NUM_CONSUMIDORES);

    for (long i = 0; i < NUM_PRODUCTORES; i++) {
        pthread_create(&th_prod[i], NULL, hilo_productor, (void*)i);
    }
    for (long j = 0; j < NUM_CONSUMIDORES; j++) {
        pthread_create(&th_cons[j], NULL, hilo_consumidor, (void*)j);
    }

    //Esperar a que terminen los productores
    for (int i = 0; i < NUM_PRODUCTORES; i++) {
        pthread_join(th_prod[i], NULL);
    }
    productores_terminaron = 1;

    for (int k = 0; k < NUM_CONSUMIDORES; k++) {
        sem_wait(&sem_vacios);
        sem_wait(&sem_mutex);
        buffer_insertar(-1);
        sem_post(&sem_mutex);
        sem_post(&sem_llenos);
    }

    //Esperar consumidores
    for (int j = 0; j < NUM_CONSUMIDORES; j++) {
        pthread_join(th_cons[j], NULL);
    }

    //Limpieza
    sem_destroy(&sem_vacios);
    sem_destroy(&sem_llenos);
    sem_destroy(&sem_mutex);
    sem_destroy(&sem_dispositivos);
    free(buffer_circular);
    free(th_prod);
    free(th_cons);

    printf(">>> Fin. Producidos=%ld, Consumidos=%ld, Dispositivos=%d\n",
           producidos, consumidos, NUM_DISPOSITIVOS);
    return 0;
}

