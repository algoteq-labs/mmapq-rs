#!/usr/bin/env python3
"""check_ffi_signatures.py: every function in src/ffi.rs has the same C type as in the headers.

The linker checks only names. A declaration with a wrong parameter compiles, and
the call passes garbage. So each one is written as a C prototype, and the C
compiler compares it with the header's: a difference is "conflicting types".

Usage: python3 scripts/check_ffi_signatures.py [--self-test]
Needs a C compiler (CC, default cc) and c/. Fails on anything it cannot read.
"""
import os, re, subprocess, sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
INCLUDE = [os.path.join(ROOT, 'c', d) for d in ('include', 'tools/mmapq-ids/include')]
HEADERS = ('mmapq.h', 'batch_payload_iterator.h', 'queue_transfer.h', 'batch_queue_transfer.h', 'mmapq_appender_id_admin.h')
BASE = {'c_char': 'char', 'c_int': 'int', 'c_uint': 'unsigned int', 'c_void': 'void', 'u8': 'uint8_t', 'u16': 'uint16_t', 'i32': 'int32_t',
        'u32': 'uint32_t', 'i64': 'int64_t', 'u64': 'uint64_t', 'usize': 'size_t', 'FILE': 'FILE'}
# Opaque to Rust as c_void, a type in C.
OPAQUE = {'IdleStrategy': 'MmapqIdleStrategy', 'Executable': 'MmapqExecutable'}
# A C enum that Rust takes as c_int: same size, another type for the compiler.
# Only c_int is replaced; any other result is compared as it is declared.
ENUM_RESULT = {'mmapq_indexed_poller_poll': 'MmapqPollResult', 'mmapq_indexed_batch_poller_poll': 'MmapqPollResult',
               'mmapq_indexed_reader_entry_status': 'MmapqEntryStatus', 'mmapq_indexed_batch_reader_entry_status': 'MmapqBatchEntryStatus',
               'MessageHandler': 'MmapqNextMove', 'BatchHandler': 'MmapqNextMove'}


def split(params):
    """the types of a parameter list; commas inside (...) do not separate"""
    out, depth, cur = [], 0, ''
    for c in params:
        if c == ',' and depth == 0:
            out.append(cur); cur = ''
            continue
        depth += (c in '(<') - (c in ')>' and not cur.endswith('-'))
        cur += c
    out.append(cur)
    return [re.sub(r'^\s*\w+\s*:\s*(?!:)', '', p).strip() for p in out if p.strip()]


def c_type(t, aliases, headers, name=''):
    """Rust type t as a C declaration of `name`"""
    t = t.strip()
    if t in aliases:
        return c_type(aliases[t], aliases, headers, name) if t not in ENUM_RESULT else c_type(aliases[t].replace('-> c_int', '-> ' + ENUM_RESULT[t]), aliases, headers, name)
    m = re.fullmatch(r'(?:Option\s*<\s*)?unsafe extern "C" fn\s*\((.*)\)\s*(?:->\s*([\w:]+))?\s*(?:>)?', t, re.S)
    if m:
        args = ', '.join(c_type(p, aliases, headers) for p in split(m[1])) or 'void'
        return '%s (*%s)(%s)' % (c_type(m[2], aliases, headers) if m[2] else 'void', name, args)
    for prefix, c in (('*mut ', ' *'), ('*const ', ' const *')):
        if t.startswith(prefix):
            return '%s%s%s' % (c_type(t[len(prefix):], aliases, headers), c, name)
    t = t.split('::')[-1]
    if t in BASE or t in OPAQUE:
        return ('%s %s' % (BASE.get(t) or OPAQUE[t], name)).strip()
    for c in (t, 'Mmapq' + t):
        if re.search(r'\b%s\b' % c, headers):
            return ('%s %s' % (c, name)).strip()
    raise ValueError('no C type for %r' % t)


def check(rust):
    """(number of functions, problems)"""
    rust = re.sub(r'/\*.*?\*/', '', re.sub(r'//[^\n]*', '', rust), flags=re.S)
    headers = ''.join(open(os.path.join(d, h)).read() for d in INCLUDE for h in sorted(os.listdir(d)) if h.endswith('.h'))
    aliases = {n: ' '.join(t.replace(',\n', ', ').split()).replace(',>', '>').replace(', >', ' >')
               for n, t in re.findall(r'pub type (\w+)\s*=\s*(Option<.*?>|unsafe extern.*?);', rust, re.S)}
    functions = re.findall(r'pub fn (\w+)\s*\((.*?)\)\s*(?:->\s*([^;{]+?))?\s*;', re.sub(r'pub type .*?;', '', rust, flags=re.S), re.S)
    read = [name for name, _, _ in functions]
    bad = ['%s: not read; only `pub fn name(...) -> type;` is' % name for name in re.findall(r'\bfn\s+(\w+)', rust) if name not in read]
    for name, params, result in functions:
        try:
            args = ', '.join(c_type(p, aliases, headers) for p in split(params)) or 'void'
            if name in ENUM_RESULT and result.strip() == 'c_int':
                r = ENUM_RESULT[name]
            else:
                r = c_type(result, aliases, headers) if result else 'void'
        except ValueError as e:
            bad.append('%s: %s' % (name, e))
            continue
        # Naming the function first makes a missing one an error too.
        source = ''.join('#include "%s"\n' % h for h in HEADERS) + 'void *use(void) { return (void *)%s; }\n%s %s(%s);\n' % (name, r, name, args)
        p = subprocess.run([os.environ.get('CC', 'cc'), '-std=gnu11', '-D_GNU_SOURCE', '-fsyntax-only', *('-I' + d for d in INCLUDE), '-xc', '-'],
                           input=source, text=True, capture_output=True)
        if p.returncode:
            bad.append('%s: declared as %s %s(%s)\n    %s' % (name, r, name, args, next((l for l in p.stderr.splitlines() if 'error' in l), p.stderr[:200])))
    return len(functions), bad


def main():
    rust = open(os.path.join(ROOT, 'src', 'ffi.rs')).read()
    if sys.argv[1:] == ['--self-test']:
        if check(rust)[1]:
            sys.exit('self-test: src/ffi.rs itself differs; run without --self-test')
        POLL = re.search(r'pub fn mmapq_indexed_poller_poll\([^)]*\) -> ', rust)[0]
        planted = [('a parameter of another size', 'length: i32,', 'length: i64,'), ('a parameter less', '        ctx: *mut c_void,\n    ) -> i64;', '    ) -> i64;'),
                   ('another result', 'pub fn mmapq_runtime_close(rt: *mut Runtime) -> c_int;', 'pub fn mmapq_runtime_close(rt: *mut Runtime);'),
                   ('another callback', 'include: BatchQueueFilterFn', 'include: QueueFilterFn'), ('a function C does not have', 'pub fn mmapq_runtime_close(', 'pub fn mmapq_runtime_closed('),
                   ('another result where C has an enum', POLL + 'c_int;', POLL + 'i64;'), ('no result where C has an enum', POLL + 'c_int;', POLL[:-4] + ';'),
                   ('a declaration in another form', 'pub fn mmapq_runtime_close(', 'fn mmapq_runtime_close('),
                   ('a type C does not have', 'rt: *const Runtime', 'rt: *const Engine')]
        for what, old, new in planted:
            at = rust.index(old)
            if not check(rust[:at] + new + rust[at + len(old):])[1]:
                sys.exit('self-test: not found: ' + what)
        print('self-test: %d planted differences found' % len(planted))
        return
    if sys.argv[1:]:
        sys.exit(__doc__)
    n, bad = check(rust)
    for b in bad:
        print('FAIL ' + b)
    if bad or n == 0:
        sys.exit('FAIL: %d of %d declarations in src/ffi.rs differ from the C headers' % (len(bad), n))
    print('PASS: %d declarations in src/ffi.rs have the types of the C headers' % n)


main()
