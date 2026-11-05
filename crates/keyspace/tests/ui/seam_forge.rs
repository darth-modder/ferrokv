// UI RED (ADR-0010 (c) step 1a H1): even downstream of `encodings` — from
// production keyspace code, which names only the public funnel surface — a
// `TableMut` cannot be forged from a bare pointer. The struct fields are
// private; handles are minted, never built.
fn forge_literal(ht: *mut encodings::hashtable::Hashtable) {
    // ERROR: fields are private; handles are minted, never built.
    let _tm = encodings::hashtable::TableMut {
        ht,
        marker: std::marker::PhantomData,
    };
}
