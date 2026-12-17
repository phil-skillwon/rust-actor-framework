//! Two-tier local registry: strong-reference single-namespace [`NameTable`] and
//! weak-reference [`EndpointDirectory`].

pub(crate) mod endpoint_dir;
pub(crate) mod name_table;

pub(crate) use endpoint_dir::EndpointDirectory;
pub(crate) use name_table::NameTable;
