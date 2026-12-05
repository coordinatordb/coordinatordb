/*!
 * The three trie formats of ICU's binary data, read in place:
 *
 * * [`utrie2::UTrie2`], the 32-bit code point trie of the collation data (`CE32` per
 *   code point, `utrie2.h`);
 * * [`ucptrie::UCPTrie`], the 16-bit "fast" code point trie of the normalization data
 *   (`norm16` per code point, `ucptrie.h`);
 * * [`uchars::UCharsTrie`], the UTF-16 string trie of the prefixes and contraction
 *   suffixes (`ucharstrie.h`).
 */

pub(crate) mod uchars;
pub(crate) mod ucptrie;
pub(crate) mod utrie2;
