/* Copyright Materialize, Inc. and contributors. All rights reserved.
 *
 * Use of this software is governed by the Business Source License
 * included in the LICENSE file at the root of this repository.
 *
 * As of the Change Date specified in that file, in accordance with
 * the Business Source License, use of this software will be governed
 * by the Apache License, Version 2.0.
 */

/*
 * Gives one C library a heap of its own. `misc/c-arena/cc` includes this file
 * ahead of every C source of a listed library, with MZ_C_ARENA set to the
 * library's name.
 *
 * The file has three layers. The backend allocates, resizes and frees for one
 * library. The shims implement the libc allocation functions on the backend.
 * The redirection points the library's calls to the libc functions at the
 * shims. A library moves to a different backend by adding one next to
 * `jemalloc_arena` and selecting it with MZ_C_ARENA_BACKEND.
 *
 * Any backend has to accept, in its free and resize, a pointer that it did
 * not allocate, and its pointers have to be valid arguments to the process's
 * `free`. Memory crosses library boundaries in both directions.
 *
 * This file must not include a header. The sources define their feature test
 * macros, such as _GNU_SOURCE, before their first include, and a libc header
 * pulled in from here would lock those macros in too early. It also has to
 * compile as C89, hence `__inline__` and no `//` comments.
 */

#if defined(MZ_C_ARENA) && !defined(MZ_C_ARENA_H) && defined(__linux__) && \
    !defined(__ASSEMBLER__) && !defined(__cplusplus)
#define MZ_C_ARENA_H

#ifndef MZ_C_ARENA_BACKEND
#define MZ_C_ARENA_BACKEND jemalloc_arena
#endif

#define MZ_C_ARENA_CAT3_(a, b, c) a##b##c
#define MZ_C_ARENA_CAT3(a, b, c) MZ_C_ARENA_CAT3_(a, b, c)
#define MZ_C_ARENA_STR_(x) #x
#define MZ_C_ARENA_STR(x) MZ_C_ARENA_STR_(x)
/* The symbol of this library's shim for `f`, such as mz_c_arena_rdkafka_malloc. */
#define MZ_C_ARENA_SYM(f) MZ_C_ARENA_CAT3(mz_c_arena_, MZ_C_ARENA, _##f)
#define MZ_C_ARENA_BACKEND_FN(f) \
    MZ_C_ARENA_CAT3(mz_c_arena_, MZ_C_ARENA_BACKEND, _##f)

/*
 * Every object of the library carries a copy of each definition. They are
 * weak, so the linker keeps one, and they sit in their own section, so
 * `--gc-sections` drops the rest.
 */
#define MZ_C_ARENA_SHARED \
    __attribute__((weak, visibility("hidden"), section(".text.mz_c_arena")))

#define MZ_C_ARENA_ENOMEM 12
#define MZ_C_ARENA_EINVAL 22
#define MZ_C_ARENA_SC_PAGESIZE 30

/*
 * libc and the process's own allocator, under private names. A second
 * declaration of the public name could conflict with the one in libc's
 * headers, and the redirection below would rename the allocator's.
 */
extern int *mz_c_arena_libc_errno(void) __asm__("__errno_location");
extern long mz_c_arena_libc_sysconf(int) __asm__("sysconf");
extern void *mz_c_arena_libc_malloc(__SIZE_TYPE__) __asm__("malloc");
extern void *mz_c_arena_libc_calloc(__SIZE_TYPE__, __SIZE_TYPE__)
    __asm__("calloc");
extern void *mz_c_arena_libc_realloc(void *, __SIZE_TYPE__) __asm__("realloc");
extern void mz_c_arena_libc_free(void *) __asm__("free");
extern int mz_c_arena_libc_posix_memalign(void **, __SIZE_TYPE__, __SIZE_TYPE__)
    __asm__("posix_memalign");

/*
 * Backend `jemalloc_arena`: one jemalloc arena per library.
 *
 * jemalloc's symbols are weak references. They are null in a binary that
 * does not make jemalloc its `malloc`, such as a test binary or a build tool,
 * and the backend then passes every call on to the process's allocator.
 */
extern void *mallocx(__SIZE_TYPE__, int) __attribute__((weak));
extern void *rallocx(void *, __SIZE_TYPE__, int) __attribute__((weak));
extern void dallocx(void *, int) __attribute__((weak));
extern int mallctl(const char *, void *, __SIZE_TYPE__ *, void *, __SIZE_TYPE__)
    __attribute__((weak));
extern int mallctlnametomib(const char *, __SIZE_TYPE__ *, __SIZE_TYPE__ *)
    __attribute__((weak));
extern int mallctlbymib(const __SIZE_TYPE__ *, __SIZE_TYPE__, void *,
    __SIZE_TYPE__ *, void *, __SIZE_TYPE__) __attribute__((weak));

/* The MALLOCX_* flags of jemalloc's <jemalloc/jemalloc.h>, stable in 5.x. */
#define MZ_C_ARENA_MALLOCX_ALIGN(a) (__builtin_ctzl(a))
#define MZ_C_ARENA_MALLOCX_ZERO 0x40
#define MZ_C_ARENA_MALLOCX_TCACHE_NONE 0x100
#define MZ_C_ARENA_MALLOCX_ARENA(a) (((int)(a) + 1) << 20)

/* The index of the library's arena. Zero until the arena exists. */
__attribute__((weak, visibility("hidden"))) unsigned MZ_C_ARENA_SYM(index);

/*
 * Creates the library's arena and names it after the library. Threads that
 * race here each create an arena and all but one stay empty.
 */
MZ_C_ARENA_SHARED __attribute__((noinline)) unsigned
MZ_C_ARENA_SYM(create)(void)
{
    unsigned index = 0, expected = 0;
    __SIZE_TYPE__ len = sizeof(index), mib[3], miblen = 3;
    const char *name = MZ_C_ARENA_STR(MZ_C_ARENA);

    if (mallctl("arenas.create", &index, &len, 0, 0) != 0 || index == 0)
        return 0;
    if (!__atomic_compare_exchange_n(&MZ_C_ARENA_SYM(index), &expected, index,
            0, __ATOMIC_SEQ_CST, __ATOMIC_SEQ_CST))
        return expected;
    if (mallctlnametomib("arena.0.name", mib, &miblen) == 0) {
        mib[1] = index;
        mallctlbymib(mib, miblen, 0, 0, (void *)&name, sizeof(name));
    }
    return index;
}

/*
 * The flags that place an allocation in the library's arena. The thread
 * cache is bypassed, because it is shared with the rest of the process and
 * would hand the library's freed slots to other code. If the arena cannot be
 * created, the allocation falls back to the process's arenas.
 */
static __inline__ int
mz_c_arena_jemalloc_arena_flags(void)
{
    unsigned index = __atomic_load_n(&MZ_C_ARENA_SYM(index), __ATOMIC_ACQUIRE);

    if (__builtin_expect(index == 0, 0)) {
        index = MZ_C_ARENA_SYM(create)();
        if (index == 0)
            return 0;
    }
    return MZ_C_ARENA_MALLOCX_ARENA(index) | MZ_C_ARENA_MALLOCX_TCACHE_NONE;
}

/* `align` is zero or a power of two. Returns null if out of memory. */
static __inline__ void *
mz_c_arena_jemalloc_arena_alloc(__SIZE_TYPE__ size, __SIZE_TYPE__ align,
    int zero)
{
    void *p = 0;
    int flags;

    if (!mallocx) {
        if (align != 0) {
            if (align < sizeof(void *))
                align = sizeof(void *);
            if (mz_c_arena_libc_posix_memalign(&p, align, size) != 0)
                return 0;
            if (zero)
                __builtin_memset(p, 0, size);
            return p;
        }
        return zero ? mz_c_arena_libc_calloc(1, size)
                    : mz_c_arena_libc_malloc(size);
    }
    flags = mz_c_arena_jemalloc_arena_flags();
    if (align != 0)
        flags |= MZ_C_ARENA_MALLOCX_ALIGN(align);
    if (zero)
        flags |= MZ_C_ARENA_MALLOCX_ZERO;
    /* A size of zero is undefined behavior in mallocx. */
    return mallocx(size != 0 ? size : 1, flags);
}

/*
 * `p` is non-null, from any arena, and `size` is non-zero. An allocation of
 * another arena stays there if it can be resized in place, and otherwise
 * moves into the library's arena.
 */
static __inline__ void *
mz_c_arena_jemalloc_arena_realloc(void *p, __SIZE_TYPE__ size)
{
    if (!mallocx)
        return mz_c_arena_libc_realloc(p, size);
    return rallocx(p, size, mz_c_arena_jemalloc_arena_flags());
}

/* `p` is non-null, from any arena. */
static __inline__ void
mz_c_arena_jemalloc_arena_free(void *p)
{
    if (!mallocx)
        mz_c_arena_libc_free(p);
    else
        dallocx(p, MZ_C_ARENA_MALLOCX_TCACHE_NONE);
}

/* The shims: the libc allocation functions, with glibc's semantics. */

static __inline__ void *
mz_c_arena_alloc(__SIZE_TYPE__ size, __SIZE_TYPE__ align, int zero)
{
    void *p = MZ_C_ARENA_BACKEND_FN(alloc)(size, align, zero);

    if (__builtin_expect(p == 0, 0))
        *mz_c_arena_libc_errno() = MZ_C_ARENA_ENOMEM;
    return p;
}

MZ_C_ARENA_SHARED void *
MZ_C_ARENA_SYM(malloc)(__SIZE_TYPE__ size)
{
    return mz_c_arena_alloc(size, 0, 0);
}

MZ_C_ARENA_SHARED void
MZ_C_ARENA_SYM(free)(void *p)
{
    if (p != 0)
        MZ_C_ARENA_BACKEND_FN(free)(p);
}

MZ_C_ARENA_SHARED void *
MZ_C_ARENA_SYM(calloc)(__SIZE_TYPE__ n, __SIZE_TYPE__ size)
{
    __SIZE_TYPE__ total;

    if (__builtin_mul_overflow(n, size, &total)) {
        *mz_c_arena_libc_errno() = MZ_C_ARENA_ENOMEM;
        return 0;
    }
    return mz_c_arena_alloc(total, 0, 1);
}

MZ_C_ARENA_SHARED void *
MZ_C_ARENA_SYM(realloc)(void *p, __SIZE_TYPE__ size)
{
    if (p == 0)
        return mz_c_arena_alloc(size, 0, 0);
    if (size == 0) {
        MZ_C_ARENA_BACKEND_FN(free)(p);
        return 0;
    }
    p = MZ_C_ARENA_BACKEND_FN(realloc)(p, size);
    if (__builtin_expect(p == 0, 0))
        *mz_c_arena_libc_errno() = MZ_C_ARENA_ENOMEM;
    return p;
}

MZ_C_ARENA_SHARED void *
MZ_C_ARENA_SYM(reallocarray)(void *p, __SIZE_TYPE__ n, __SIZE_TYPE__ size)
{
    __SIZE_TYPE__ total;

    if (__builtin_mul_overflow(n, size, &total)) {
        *mz_c_arena_libc_errno() = MZ_C_ARENA_ENOMEM;
        return 0;
    }
    return MZ_C_ARENA_SYM(realloc)(p, total);
}

MZ_C_ARENA_SHARED int
MZ_C_ARENA_SYM(posix_memalign)(void **out, __SIZE_TYPE__ align,
    __SIZE_TYPE__ size)
{
    void *p;

    if (align % sizeof(void *) != 0 || align == 0 || (align & (align - 1)) != 0)
        return MZ_C_ARENA_EINVAL;
    p = MZ_C_ARENA_BACKEND_FN(alloc)(size, align, 0);
    if (p == 0)
        return MZ_C_ARENA_ENOMEM;
    *out = p;
    return 0;
}

MZ_C_ARENA_SHARED void *
MZ_C_ARENA_SYM(aligned_alloc)(__SIZE_TYPE__ align, __SIZE_TYPE__ size)
{
    if (align == 0 || (align & (align - 1)) != 0) {
        *mz_c_arena_libc_errno() = MZ_C_ARENA_EINVAL;
        return 0;
    }
    return mz_c_arena_alloc(size, align, 0);
}

MZ_C_ARENA_SHARED void *
MZ_C_ARENA_SYM(memalign)(__SIZE_TYPE__ align, __SIZE_TYPE__ size)
{
    return MZ_C_ARENA_SYM(aligned_alloc)(align, size);
}

MZ_C_ARENA_SHARED void *
MZ_C_ARENA_SYM(valloc)(__SIZE_TYPE__ size)
{
    return mz_c_arena_alloc(size,
        (__SIZE_TYPE__)mz_c_arena_libc_sysconf(MZ_C_ARENA_SC_PAGESIZE), 0);
}

MZ_C_ARENA_SHARED char *
MZ_C_ARENA_SYM(strndup)(const char *s, __SIZE_TYPE__ max)
{
    __SIZE_TYPE__ len = 0;
    char *copy;

    while (len < max && s[len] != '\0')
        len++;
    copy = mz_c_arena_alloc(len + 1, 0, 0);
    if (copy != 0) {
        __builtin_memcpy(copy, s, len);
        copy[len] = '\0';
    }
    return copy;
}

MZ_C_ARENA_SHARED char *
MZ_C_ARENA_SYM(strdup)(const char *s)
{
    return MZ_C_ARENA_SYM(strndup)(s, (__SIZE_TYPE__)-1);
}

/*
 * The redirection. The pragma renames the symbol that a libc function
 * compiles to, so it leaves alone struct members and macros that share the
 * function's name, which a `#define malloc` would rewrite. Only calls from
 * the library's own objects are renamed. What libc allocates on the
 * library's behalf, in `getaddrinfo` or `asprintf`, stays in the process's
 * arenas.
 */
#define MZ_C_ARENA_PRAGMA_(x) _Pragma(#x)
#define MZ_C_ARENA_PRAGMA(x) MZ_C_ARENA_PRAGMA_(x)
#define MZ_C_ARENA_REDIRECT(f) \
    MZ_C_ARENA_PRAGMA(redefine_extname f MZ_C_ARENA_SYM(f))

MZ_C_ARENA_REDIRECT(malloc)
MZ_C_ARENA_REDIRECT(free)
MZ_C_ARENA_REDIRECT(calloc)
MZ_C_ARENA_REDIRECT(realloc)
MZ_C_ARENA_REDIRECT(reallocarray)
MZ_C_ARENA_REDIRECT(posix_memalign)
MZ_C_ARENA_REDIRECT(aligned_alloc)
MZ_C_ARENA_REDIRECT(memalign)
MZ_C_ARENA_REDIRECT(valloc)
MZ_C_ARENA_REDIRECT(strdup)
MZ_C_ARENA_REDIRECT(strndup)

#endif
