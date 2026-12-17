//! Makra Korei.
//!
//! `#[derive(Envelope)]` robi z nazwanej struktury kopertę konfiguracji (FW-56, FW-57):
//!
//! ```ignore
//! /// Konfiguracja serwera.
//! #[derive(Debug, korea::Envelope)]
//! #[envelope(kind = "korea_server")]
//! pub struct ServerEnvelope {
//!     /// Adres, na którym serwer przyjmuje połączenia.
//!     #[field(default = "127.0.0.1:8080")]
//!     pub listen: std::net::SocketAddr,
//! }
//! ```
//!
//! Rodzaj wyznacza przedrostek zmiennych (`KOREA_SERVER_`), nazwa pola ich końcówkę
//! (`LISTEN`). Typ pola wyznacza rodzaj wartości i parser (`korea::envelope::Value`),
//! komentarz dokumentacyjny staje się opisem pola. Jedyny atrybut pola to
//! `default = "..."`.

use proc_macro::TokenStream;
use quote::quote;
use syn::spanned::Spanned;
use syn::{Attribute, Data, DeriveInput, Expr, ExprLit, Fields, Lit, Meta, parse_macro_input};

#[proc_macro_derive(Envelope, attributes(envelope, field))]
pub fn derive_envelope(item: TokenStream) -> TokenStream {
    let input = parse_macro_input!(item as DeriveInput);
    match expand(&input) {
        Ok(tokens) => tokens.into(),
        Err(error) => error.to_compile_error().into(),
    }
}

fn expand(input: &DeriveInput) -> syn::Result<proc_macro2::TokenStream> {
    let name = &input.ident;
    let kind = envelope_kind(input)?;

    let Data::Struct(data) = &input.data else {
        return Err(syn::Error::new(
            input.span(),
            "Envelope supports only structs",
        ));
    };
    let Fields::Named(fields) = &data.fields else {
        return Err(syn::Error::new(
            input.span(),
            "Envelope requires named fields",
        ));
    };

    let mut specs = Vec::new();
    let mut reads = Vec::new();
    for field in &fields.named {
        let ident = field.ident.as_ref().expect("named fields have names");
        let ty = &field.ty;
        let suffix = ident.to_string().to_uppercase();
        let description = doc_text(&field.attrs);
        let default = match field_default(&field.attrs)? {
            Some(value) => quote! { ::core::option::Option::Some(#value) },
            None => quote! { ::core::option::Option::None },
        };

        specs.push(quote! {
            ::korea::envelope::Field {
                suffix: #suffix,
                kind: <#ty as ::korea::envelope::Value>::KIND,
                optional: <#ty as ::korea::envelope::Value>::OPTIONAL,
                default: #default,
                description: #description,
            }
        });
        let index = specs.len() - 1;
        reads.push(quote! {
            #ident: variables.value::<#ty>(Self::KIND, &Self::FIELDS[#index])?
        });
    }

    Ok(quote! {
        impl ::korea::envelope::Envelope for #name {
            const KIND: &'static str = #kind;
            const FIELDS: &'static [::korea::envelope::Field] = &[#(#specs),*];

            fn read(
                variables: &::korea::envelope::Variables,
            ) -> ::core::result::Result<Self, ::korea::envelope::EnvelopeError> {
                ::core::result::Result::Ok(Self {
                    #(#reads),*
                })
            }
        }
    })
}

/// Rodzaj z `#[envelope(kind = "...")]`: nazwa w snake_case.
fn envelope_kind(input: &DeriveInput) -> syn::Result<syn::LitStr> {
    let mut kind: Option<syn::LitStr> = None;
    for attr in input
        .attrs
        .iter()
        .filter(|attr| attr.path().is_ident("envelope"))
    {
        attr.parse_nested_meta(|meta| {
            if meta.path.is_ident("kind") {
                kind = Some(meta.value()?.parse()?);
                Ok(())
            } else {
                Err(meta.error("unknown envelope attribute"))
            }
        })?;
    }
    let Some(kind) = kind else {
        return Err(syn::Error::new(
            input.span(),
            "Envelope requires #[envelope(kind = \"...\")]",
        ));
    };

    let value = kind.value();
    let snake_case = !value.is_empty()
        && value.starts_with(|first: char| first.is_ascii_lowercase())
        && value
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'_');
    if !snake_case {
        return Err(syn::Error::new(
            kind.span(),
            "the kind is a name in snake_case, e.g. \"korea_server\"",
        ));
    }
    Ok(kind)
}

/// Wartość domyślna z `#[field(default = "...")]`.
fn field_default(attrs: &[Attribute]) -> syn::Result<Option<syn::LitStr>> {
    let mut default = None;
    for attr in attrs.iter().filter(|attr| attr.path().is_ident("field")) {
        attr.parse_nested_meta(|meta| {
            if meta.path.is_ident("default") {
                default = Some(meta.value()?.parse()?);
                Ok(())
            } else {
                Err(meta.error("unknown field attribute"))
            }
        })?;
    }
    Ok(default)
}

/// Komentarz dokumentacyjny jako jeden akapit z pojedynczymi spacjami.
fn doc_text(attrs: &[Attribute]) -> String {
    let lines: Vec<String> = attrs
        .iter()
        .filter_map(|attr| match &attr.meta {
            Meta::NameValue(pair) if pair.path.is_ident("doc") => match &pair.value {
                Expr::Lit(ExprLit {
                    lit: Lit::Str(text),
                    ..
                }) => Some(text.value().trim().to_owned()),
                _ => None,
            },
            _ => None,
        })
        .filter(|line| !line.is_empty())
        .collect();
    lines.join(" ")
}
