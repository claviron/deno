const core = globalThis.Deno.core;

// Construction goes through the static factories; the token keeps `new`
// from producing a handle that points at nothing.
const TOKEN = Symbol("claviron.orbit.atomic");

// The id says which type the value is: its text form is
// `<type>:<slot>:<epoch>`, such as `i64:12:3`.
const KINDS = new Map([
    ["i64", "int"],
    ["u64", "uint"],
    ["f64", "float"],
    ["bool", "bool"],
]);

// A value crosses to Rust as its 64 bits in a BigInt. A float's bits are
// read through one shared buffer, so NaN, the infinities and -0 survive.
const FLOAT = new Float64Array(1);
const BITS = new BigUint64Array(FLOAT.buffer);

function integer(value, what) {
    if (typeof value === "bigint") {
        return value;
    }
    if (typeof value === "number" && Number.isSafeInteger(value)) {
        return BigInt(value);
    }
    throw new TypeError(`${what} Orbital takes a safe integer or a bigint`);
}

function encode(kind, value) {
    switch (kind) {
        case "int": {
            const word = integer(value, "an int");
            if (BigInt.asIntN(64, word) !== word) {
                throw new RangeError("an int Orbital takes a signed 64-bit integer");
            }
            return BigInt.asUintN(64, word);
        }
        case "uint": {
            const word = integer(value, "a uint");
            if (BigInt.asUintN(64, word) !== word) {
                throw new RangeError("a uint Orbital takes an unsigned 64-bit integer");
            }
            return word;
        }
        case "float":
            if (typeof value === "bigint") {
                value = Number(value);
            }
            if (typeof value !== "number") {
                throw new TypeError("a float Orbital takes a number");
            }
            FLOAT[0] = value;
            return BITS[0];
        default:
            if (typeof value !== "boolean") {
                throw new TypeError("a bool Orbital takes a boolean");
            }
            return value ? 1n : 0n;
    }
}

// What `add` takes. A uint is added to with wrapping, so subtracting from
// one is adding the two's complement of the amount.
function amount(kind, by) {
    if (kind === "uint" && integer(by, "a uint") < 0n) {
        return encode("int", by);
    }
    return encode(kind, by);
}

function decode(kind, word) {
    switch (kind) {
        case "int":
            return BigInt.asIntN(64, word);
        case "uint":
            return BigInt.asUintN(64, word);
        case "float":
            BITS[0] = word;
            return FLOAT[0];
        default:
            return word !== 0n;
    }
}

// What this isolate opened for a handle is dropped when its `Orbital` is
// collected. Only the isolate's own bookkeeping goes: the shared value stays
// in the fleet's table, and its id opens it again.
const OPENED = new FinalizationRegistry((handle) => {
    core.ops.op_claviron_orbit_atomic_close(handle);
});

// One 64-bit value shared by every process of the fleet, with the operations
// of an atomic.
//
// A value is declared, not allocated: `Orbital.int()`, `.uint()`, `.float()`
// and `.bool()` each take one slot of the fleet's table, and that slot is
// held for the life of the fleet. Nothing releases a single value, and a
// handle that is dropped or collected gives nothing back. Declare a value
// once and share its id; a script that declares one per request fills the
// table, after which declaring throws.
//
// The handle holds the id and, from its first read or write, what this
// isolate opened for it. Every process that opens the same id reads and
// updates the same value. JavaScript has no operator overloading, so
// `n.add(1)` is the spelling of `n += 1`; where an operator wants a
// primitive, `valueOf()` reads the value, so `n > 3` and `${n}` work and
// yield plain values, not handles. `JSON.stringify(orbital)` carries the id:
// an Orbital crosses an event or an invocation by reference, and
// `Orbital.open(id)` on the other side is the same value.
class Orbital {
    #id;
    #kind;
    #handle = 0;

    constructor(id, kind, token) {
        if (token !== TOKEN) {
            throw new TypeError("use Orbital.int(), .uint(), .float(), .bool() or .open()");
        }
        this.#id = id;
        this.#kind = kind;
    }

    static #declare(type, value) {
        const kind = KINDS.get(type);
        const id = core.ops.op_claviron_orbit_atomic_allocate(type, encode(kind, value));
        return new Orbital(id, kind, TOKEN);
    }

    // Each of these four takes a slot for the life of the fleet.

    // A signed 64-bit integer; reads are BigInts.
    static int(value = 0n) {
        return Orbital.#declare("i64", value);
    }

    // An unsigned 64-bit integer; reads are BigInts.
    static uint(value = 0n) {
        return Orbital.#declare("u64", value);
    }

    static float(value = 0) {
        return Orbital.#declare("f64", value);
    }

    static bool(value = false) {
        return Orbital.#declare("bool", value);
    }

    // The value an id names, checked against the fleet's table: an id from
    // before the table was last reset, or text that is not an id, throws.
    static open(id) {
        const orbital = revived(String(id));
        orbital.#opened();
        return orbital;
    }

    // `<type>:<slot>:<epoch>`: what other processes open.
    get id() {
        return this.#id;
    }

    // "int", "uint", "float" or "bool".
    get kind() {
        return this.#kind;
    }

    // What this isolate opened for the id, opened on first use.
    #opened() {
        if (this.#handle === 0) {
            this.#handle = core.ops.op_claviron_orbit_atomic_open(this.#id);
            OPENED.register(this, this.#handle);
        }
        return this.#handle;
    }

    get() {
        return decode(this.#kind, core.ops.op_claviron_orbit_atomic_load(this.#opened()));
    }

    set(value) {
        core.ops.op_claviron_orbit_atomic_store(this.#opened(), encode(this.#kind, value));
        return this;
    }

    // Atomic add on an int, uint or float; the new value comes back. An
    // integer wraps on overflow. A negative amount subtracts, from a uint
    // too.
    add(by = 1) {
        if (this.#kind === "bool") {
            throw new TypeError("a bool Orbital has no arithmetic");
        }
        return decode(this.#kind, core.ops.op_claviron_orbit_atomic_add(this.#opened(), amount(this.#kind, by)));
    }

    // Store `next` only if the value is still `current`, in one atomic step.
    // The value that was there comes back, as `Atomics.compareExchange`
    // does: it is `current` when the store happened and something else when
    // it did not. A float is compared by its bits, so 0 is not -0.
    compareExchange(current, next) {
        return decode(this.#kind, core.ops.op_claviron_orbit_atomic_compare_exchange(
            this.#opened(),
            encode(this.#kind, current),
            encode(this.#kind, next),
        ));
    }

    // Resolves with the value once it is no longer `current`, written by any
    // process; the isolate keeps running meanwhile. It resolves at once when
    // the value already differs, so `seen = await n.wait(seen)` in a loop
    // misses no change made between two waits. Ten writes while waiting
    // resolve it once, with the latest value. Rejects when this JavaScript
    // runtime is stopping.
    wait(current) {
        return core.ops.op_claviron_orbit_atomic_wait(this.#opened(), encode(this.#kind, current))
            .then(word => decode(this.#kind, word));
    }

    valueOf() {
        return this.get();
    }

    toString() {
        return String(this.get());
    }

    // The wire form, `{"@orbital": id, "kind": kind}`. A payload carrying
    // an Orbital crosses an event or an invocation by reference, and
    // `revive` on the other side hands back a handle without touching
    // shared memory.
    toJSON() {
        return { [MARKER]: this.#id, kind: this.#kind };
    }
}

const MARKER = "@orbital";

// A handle for an id that has not been opened yet. The type is read from
// the id; text that does not start with one is not an id.
function revived(id) {
    const kind = KINDS.get(id.slice(0, Math.max(id.indexOf(":"), 0)));
    if (kind === undefined) {
        throw new TypeError(`Orbital: not an orbital id: ${JSON.stringify(id)}`);
    }
    return new Orbital(id, kind, TOKEN);
}

// A `JSON.parse` reviver: every `{"@orbital": id}` becomes a handle. The id
// alone says which type it is; a `kind` beside it is not consulted. The
// table is first asked when the handle is used.
function revive(_key, value) {
    if (value === null || typeof value !== "object" || typeof value[MARKER] !== "string") {
        return value;
    }
    return revived(value[MARKER]);
}

Object.freeze(Orbital);
Object.defineProperty(globalThis, Symbol.for("claviron.orbit.atomic"), {
    configurable: false,
    enumerable: false,
    writable: false,
    value: Object.freeze({ Orbital, revive }),
});
