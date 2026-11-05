// UI RED (ADR-0010 (c) step 1a H1): the sanctioned mint ties the witness
// lifetime to a borrow, so a `TableMut<'static>` cannot be forged from a bare
// pointer — even downstream of `encodings`, from production keyspace code.
fn forge_static<'a>(ht: *mut encodings::hashtable::Hashtable, tok: &'a mut ()) {
    // ERROR: the mint binds the witness lifetime to the borrow, so it cannot
    // escape as `'static`.
    let _tm: encodings::hashtable::TableMut<'static> =
        unsafe { encodings::hashtable::TableMut::mint(ht, tok) };
}
