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
 * Thread caches: one jemalloc tcache per thread and library. With
 * MZ_C_ARENA_TCACHE=0 there are none, and every allocation and free takes a
 * lock of the arena.
 */
#ifndef MZ_C_ARENA_TCACHE
#define MZ_C_ARENA_TCACHE 1
#endif

#if MZ_C_ARENA_TCACHE

extern int mz_c_arena_libc_key_create(unsigned *, void (*)(void *))
    __asm__("pthread_key_create") __attribute__((weak));
extern int mz_c_arena_libc_key_delete(unsigned) __asm__("pthread_key_delete")
    __attribute__((weak));
extern int mz_c_arena_libc_setspecific(unsigned, const void *)
    __asm__("pthread_setspecific") __attribute__((weak));

/*
 * The address ranges that jemalloc has mapped for the library's arena. They
 * answer whether a pointer is the library's without a lock, which jemalloc's
 * `arenas.lookup` cannot. A range that does not fit is left out, and its
 * pointers are then treated as foreign, which is safe.
 */
#define MZ_C_ARENA_RANGES 64
__attribute__((weak, visibility("hidden")))
    __UINTPTR_TYPE__ MZ_C_ARENA_SYM(ranges)[MZ_C_ARENA_RANGES][2];
__attribute__((weak, visibility("hidden"))) unsigned MZ_C_ARENA_SYM(nranges);

/* The arena's extent_hooks_t, nine functions, and jemalloc's default one. */
typedef void mz_c_arena_hook_t(void);
__attribute__((weak, visibility("hidden")))
    mz_c_arena_hook_t *MZ_C_ARENA_SYM(hooks)[9];
__attribute__((weak, visibility("hidden")))
    mz_c_arena_hook_t **MZ_C_ARENA_SYM(default_hooks);

typedef void *mz_c_arena_extent_alloc_t(void *, void *, __SIZE_TYPE__,
    __SIZE_TYPE__, unsigned char *, unsigned char *, unsigned);

/* The arena's extent_alloc_t: maps with the default hook, records the range. */
MZ_C_ARENA_SHARED void *
MZ_C_ARENA_SYM(extent_alloc)(void *hooks, void *addr, __SIZE_TYPE__ size,
    __SIZE_TYPE__ align, unsigned char *zero, unsigned char *commit,
    unsigned arena)
{
    mz_c_arena_hook_t **dflt =
        __atomic_load_n(&MZ_C_ARENA_SYM(default_hooks), __ATOMIC_ACQUIRE);
    __UINTPTR_TYPE__ (*ranges)[2] = MZ_C_ARENA_SYM(ranges), lo, hi, expected;
    unsigned i, n = __atomic_load_n(&MZ_C_ARENA_SYM(nranges), __ATOMIC_ACQUIRE);

    (void)hooks;
    lo = (__UINTPTR_TYPE__)((mz_c_arena_extent_alloc_t *)dflt[0])(dflt, addr,
        size, align, zero, commit, arena);
    if (lo == 0)
        return 0;
    hi = lo + size;
    /* Grow a range that the mapping touches, which is the usual case. */
    for (i = 0; i < n && i < MZ_C_ARENA_RANGES; i++) {
        expected = hi;
        if (__atomic_compare_exchange_n(&ranges[i][0], &expected, lo, 0,
                __ATOMIC_SEQ_CST, __ATOMIC_SEQ_CST))
            return (void *)lo;
        expected = lo;
        if (__atomic_compare_exchange_n(&ranges[i][1], &expected, hi, 0,
                __ATOMIC_SEQ_CST, __ATOMIC_SEQ_CST))
            return (void *)lo;
    }
    /* The end is stored last: a half-written range contains nothing. */
    i = __atomic_fetch_add(&MZ_C_ARENA_SYM(nranges), 1, __ATOMIC_SEQ_CST);
    if (i < MZ_C_ARENA_RANGES) {
        __atomic_store_n(&ranges[i][0], lo, __ATOMIC_SEQ_CST);
        __atomic_store_n(&ranges[i][1], hi, __ATOMIC_SEQ_CST);
    }
    return (void *)lo;
}

/*
 * The arena's extent_dalloc_t. It refuses, so jemalloc keeps the mapping for
 * the arena, as it does anyway with `retain`. An address that was the
 * library's once therefore never becomes another arena's.
 */
MZ_C_ARENA_SHARED unsigned char
MZ_C_ARENA_SYM(extent_dalloc)(void *hooks, void *addr, __SIZE_TYPE__ size,
    unsigned char committed, unsigned arena)
{
    (void)hooks, (void)addr, (void)size, (void)committed, (void)arena;
    return 1;
}

/*
 * The arena's hooks: the default ones, except for the two above. Null if
 * they cannot be read, and the arena then has no ranges. Racing threads
 * store the same values, and the pointer to the default is stored first.
 */
static __inline__ void *
mz_c_arena_jemalloc_arena_hooks(void)
{
    mz_c_arena_hook_t **dflt = 0, **hooks = MZ_C_ARENA_SYM(hooks);
    __SIZE_TYPE__ len = sizeof(dflt);
    int i;

    if (mallctl("arena.0.extent_hooks", &dflt, &len, 0, 0) != 0 || dflt == 0)
        return 0;
    __atomic_store_n(&MZ_C_ARENA_SYM(default_hooks), dflt, __ATOMIC_SEQ_CST);
    for (i = 2; i < 9; i++)
        __atomic_store_n(&hooks[i], dflt[i], __ATOMIC_SEQ_CST);
    __atomic_store_n(&hooks[0],
        (mz_c_arena_hook_t *)MZ_C_ARENA_SYM(extent_alloc), __ATOMIC_SEQ_CST);
    __atomic_store_n(&hooks[1],
        (mz_c_arena_hook_t *)MZ_C_ARENA_SYM(extent_dalloc), __ATOMIC_SEQ_CST);
    return hooks;
}

/* Whether `p` is in the library's arena. Never true for a foreign pointer. */
static __inline__ int
mz_c_arena_jemalloc_arena_owns(const void *p)
{
    __UINTPTR_TYPE__ (*ranges)[2] = MZ_C_ARENA_SYM(ranges);
    unsigned i, n = __atomic_load_n(&MZ_C_ARENA_SYM(nranges), __ATOMIC_ACQUIRE);

    for (i = 0; i < n && i < MZ_C_ARENA_RANGES; i++) {
        if ((__UINTPTR_TYPE__)p >=
                __atomic_load_n(&ranges[i][0], __ATOMIC_ACQUIRE) &&
            (__UINTPTR_TYPE__)p <
                __atomic_load_n(&ranges[i][1], __ATOMIC_ACQUIRE))
            return 1;
    }
    return 0;
}

/*
 * The calling thread's cache for the library, as the cache bits of a
 * MALLOCX_TCACHE flag shifted down: 0 before the first use, 1 for none
 * (MALLOCX_TCACHE_NONE), otherwise the index of a jemalloc tcache plus 2.
 */
__attribute__((weak, visibility("hidden"))) __thread unsigned
    MZ_C_ARENA_SYM(tcache);

/* The pthread key that destroys a thread's cache, plus 1. Zero until made. */
__attribute__((weak, visibility("hidden"))) unsigned MZ_C_ARENA_SYM(key);

/*
 * Runs when a thread exits. Destroying the cache returns its slots to the
 * arena and frees its index. Destructors that run later on this thread find
 * no cache, because jemalloc aborts on a destroyed one.
 */
MZ_C_ARENA_SHARED void
MZ_C_ARENA_SYM(tcache_destroy)(void *value)
{
    unsigned tcache = (unsigned)(__UINTPTR_TYPE__)value - 2;

    MZ_C_ARENA_SYM(tcache) = 1;
    mallctl("tcache.destroy", 0, 0, &tcache, sizeof(tcache));
}

/*
 * Creates the calling thread's cache. The thread has none while this runs,
 * and none for good if jemalloc is out of tcache indexes (4094 for the whole
 * process) or the destructor cannot be armed. It never uses the automatic
 * cache, which the rest of the process shares.
 */
MZ_C_ARENA_SHARED __attribute__((noinline)) unsigned
MZ_C_ARENA_SYM(tcache_create)(void)
{
    unsigned tcache = 0, key = 0, expected = 0;
    __SIZE_TYPE__ len = sizeof(tcache);

    MZ_C_ARENA_SYM(tcache) = 1;
    if (!mz_c_arena_libc_key_create || !mz_c_arena_libc_setspecific)
        return 1;
    key = __atomic_load_n(&MZ_C_ARENA_SYM(key), __ATOMIC_ACQUIRE);
    if (key == 0) {
        if (mz_c_arena_libc_key_create(&key, MZ_C_ARENA_SYM(tcache_destroy)))
            return 1;
        if (__atomic_compare_exchange_n(&MZ_C_ARENA_SYM(key), &expected,
                key + 1, 0, __ATOMIC_SEQ_CST, __ATOMIC_SEQ_CST)) {
            key += 1;
        } else {
            mz_c_arena_libc_key_delete(key);
            key = expected;
        }
    }
    if (mallctl("tcache.create", &tcache, &len, 0, 0) != 0)
        return 1;
    if (mz_c_arena_libc_setspecific(key - 1,
            (void *)(__UINTPTR_TYPE__)(tcache + 2)) != 0) {
        mallctl("tcache.destroy", 0, 0, &tcache, sizeof(tcache));
        return 1;
    }
    return MZ_C_ARENA_SYM(tcache) = tcache + 2;
}

/* The MALLOCX_TCACHE flag of the calling thread's cache for the library. */
static __inline__ int
mz_c_arena_jemalloc_arena_tcache(void)
{
    unsigned tcache = MZ_C_ARENA_SYM(tcache);

    if (__builtin_expect(tcache == 0, 0))
        tcache = MZ_C_ARENA_SYM(tcache_create)();
    return (int)(tcache << 8);
}

#else

#define mz_c_arena_jemalloc_arena_hooks() ((void *)0)
#define mz_c_arena_jemalloc_arena_owns(p) 0
#define mz_c_arena_jemalloc_arena_tcache() MZ_C_ARENA_MALLOCX_TCACHE_NONE

#endif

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
    void *hooks = mz_c_arena_jemalloc_arena_hooks();

    if (mallctl("arenas.create", &index, &len, hooks ? &hooks : 0,
            hooks ? sizeof(hooks) : 0) != 0 || index == 0)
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
 * The flags that place an allocation in the library's arena, through the
 * thread's cache for the library if `cache` is set. The automatic thread
 * cache is never used: the rest of the process shares it. If the arena
 * cannot be created, the allocation falls back to the process's arenas.
 */
static __inline__ int
mz_c_arena_jemalloc_arena_flags(int cache)
{
    unsigned index = __atomic_load_n(&MZ_C_ARENA_SYM(index), __ATOMIC_ACQUIRE);

    if (__builtin_expect(index == 0, 0)) {
        index = MZ_C_ARENA_SYM(create)();
        if (index == 0)
            return 0;
    }
    return MZ_C_ARENA_MALLOCX_ARENA(index) |
        (cache ? mz_c_arena_jemalloc_arena_tcache()
               : MZ_C_ARENA_MALLOCX_TCACHE_NONE);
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
    flags = mz_c_arena_jemalloc_arena_flags(1);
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
 * moves into the library's arena. rallocx frees `p` into the cache it is
 * given when it moves the allocation, hence the rule of the free below.
 */
static __inline__ void *
mz_c_arena_jemalloc_arena_realloc(void *p, __SIZE_TYPE__ size)
{
    if (!mallocx)
        return mz_c_arena_libc_realloc(p, size);
    return rallocx(p, size,
        mz_c_arena_jemalloc_arena_flags(mz_c_arena_jemalloc_arena_owns(p)));
}

/*
 * `p` is non-null, from any arena. A thread cache hands a slot that was
 * freed into it to the next allocation of that size, whatever arena the slot
 * is in. So only the library's own pointers go into its cache. Any other
 * pointer bypasses the caches and returns to its arena.
 */
static __inline__ void
mz_c_arena_jemalloc_arena_free(void *p)
{
    if (!mallocx)
        mz_c_arena_libc_free(p);
    else if (mz_c_arena_jemalloc_arena_owns(p))
        dallocx(p, mz_c_arena_jemalloc_arena_tcache());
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
