#include <stdio.h>
#include <pthread.h>
#include <semaphore.h>
#include <stdlib.h>
#include <time.h>
#include <errno.h>

#define RANGE 1000000000
#define BASE   500000000

int rICrange = RANGE;
int rICbase = BASE;
int rOOCrange = RANGE;
int rOOCbase = BASE;
int wICrange = RANGE;
int wICbase = BASE;
int wOOCrange = RANGE;
int wOOCbase = BASE;
int keepgoing = 1;
int totalReads = 0;
int totalWrites = 0;
int readCount = 0;
sem_t mutex;
sem_t rw_mutex;
sem_t count_mutex;

void threadSleep(int range, int base) {
    struct timespec t;
    t.tv_sec = 0;
    t.tv_nsec = (rand() % range) + base;
    nanosleep(&t, 0);
}

void* readers(void* args) {
    int id = *((int*)args);

    while (keepgoing) {
        // Sleep outside of critical section.
        threadSleep(rOOCrange, rOOCbase);

        // Acquire reader lock.
        sem_wait(&mutex);
        readCount++;

        if (readCount == 1) {
            sem_wait(&rw_mutex);
        }

        sem_post(&mutex);

        // Enter critical reader section.
        sem_wait(&count_mutex);
        totalReads++;
        sem_post(&count_mutex);

        // Sleep inside of critical section.
        printf("Reader %d starting to read\n", id);
        threadSleep(rICrange, rICbase);
        printf("Reader %d finishing reading\n", id);

        // Release reader lock.
        sem_wait(&mutex);
        readCount--;

        if (readCount == 0) {
            sem_post(&rw_mutex);
        }

        sem_post(&mutex);
    }

    printf("Reader %d quitting\n", id);
    return NULL;
}

void* writers(void* args) {
    int id = *((int*)args);

    while (keepgoing) {
        // Sleep outside of critical section.
        threadSleep(wOOCrange, wOOCbase);

        // Acquire writer lock.
        sem_wait(&rw_mutex);

        // Enter critical writer section.
        sem_wait(&count_mutex);
        totalWrites++;
        sem_post(&count_mutex);

        // Sleep inside of critical section.
        printf("Writer %d starting to write\n", id);
        threadSleep(wICrange, wICbase);
        printf("Writer %d finishing writing\n", id);

        // Release writer lock.
        sem_post(&rw_mutex);
    }

    printf("Writer %d quitting\n", id);
    return NULL;
}

int main(int argc, char** argv) {
    int numRThreads = 0;
    int numWThreads = 0;

    // Throw error for invalid number of arguments.
    if (argc != 11) {
        printf("Usage: %s <reader in critical section sleep range> "
               "<reader in critical section sleep base> \n\t"
               "<reader out of critical section sleep range> "
               "<reader out of critical section sleep base> \n\t"
               "<writer in critical section sleep range> "
               "<writer in critical section sleep base> \n\t"
               "<writer out of critical section sleep range> "
               "<writer out of critical section sleep base> \n\t"
               "<number of readers> <number of writers>\n",
               argv[0]);
        exit(EXIT_FAILURE);
    }

    // Parse arguments.
    rICrange = atoi(argv[1]);
    rICbase  = atoi(argv[2]);
    rOOCrange = atoi(argv[3]);
    rOOCbase  = atoi(argv[4]);
    wICrange = atoi(argv[5]);
    wICbase  = atoi(argv[6]);
    wOOCrange = atoi(argv[7]);
    wOOCbase  = atoi(argv[8]);
    numRThreads = atoi(argv[9]);
    numWThreads = atoi(argv[10]);

    // Seed RNG.
    srand(time(NULL));

    // Allocate pthreads and ids.
    pthread_t *rThreads = malloc(sizeof(pthread_t) * numRThreads);
    pthread_t *wThreads = malloc(sizeof(pthread_t) * numWThreads);
    int *rIds = malloc(sizeof(int) * numRThreads);
    int *wIds = malloc(sizeof(int) * numWThreads);

    // Throw error for memory allocation failure.
    if (!rThreads || !wThreads || !rIds || !wIds) {
        fprintf(stderr, "Memory allocation failed\n");
        exit(EXIT_FAILURE);
    }

    // Initialize semaphores.
    sem_init(&mutex, 0, 1);
    sem_init(&rw_mutex, 0, 1);
    sem_init(&count_mutex, 0, 1);

    // Create reader threads.
    for (int i = 0; i < numRThreads; i++) {
        rIds[i] = i;
        pthread_create(&rThreads[i], NULL, readers, &rIds[i]);
    }

    // Create writer threads.
    for (int i = 0; i < numWThreads; i++) {
        wIds[i] = i;
        pthread_create(&wThreads[i], NULL, writers, &wIds[i]);
    }

    // Wait for user input before terminating.
    char buf[256];
    scanf("%255s", buf);
    keepgoing = 0;

    // Wait for reader threads to quit.
    for (int i = 0; i < numRThreads; i++) {
        pthread_join(rThreads[i], NULL);
    }

    // Wait for writer threads to quit.
    for (int i = 0; i < numWThreads; i++) {
        pthread_join(wThreads[i], NULL);
    }

    // Print results.
    printf("Total number of reads: %d\nTotal number of writes: %d\n",
           totalReads, totalWrites);

    // Clean up resources before returning.
    sem_destroy(&mutex);
    sem_destroy(&rw_mutex);
    sem_destroy(&count_mutex);
    free(rThreads);
    free(wThreads);
    free(rIds);
    free(wIds);
    return EXIT_SUCCESS;
}
