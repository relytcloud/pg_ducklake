/* Linked with --wrap=dlopen so DuckDB extensions bind to their own symbols first. */
#ifdef __linux__
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#include <dlfcn.h>

void *__real_dlopen(const char *file, int mode);
void *__wrap_dlopen(const char *file, int mode);

void *__wrap_dlopen(const char *file, int mode) {
#ifdef RTLD_DEEPBIND
    mode |= RTLD_DEEPBIND;
#endif
    return __real_dlopen(file, mode);
}
#endif
