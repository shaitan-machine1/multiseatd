// SPDX-License-Identifier: GPL-3.0-only
use proc_macro::TokenStream;
use quote::quote;
#[proc_macro_attribute]
pub fn test(_: TokenStream, item: TokenStream) -> TokenStream {
    let mut function = syn::parse_macro_input!(item as syn::ItemFn);
    function.sig.asyncness = None;
    let body = function.block;
    function.block = syn::parse_quote!({ server_execution::block_on(async #body) });
    quote!(#[test] #function).into()
}
