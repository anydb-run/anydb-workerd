use std::ffi::CString;
use std::ffi::c_char;
use std::ptr;

use anydb_spi_type::TenantId;
use anydb_spi_worker::HeaderItem;
use anydb_spi_worker::WorkerBundle;
use anydb_spi_worker::WorkerChunkKind;
use anydb_spi_worker::WorkerErr;
use anydb_spi_worker::WorkerReq;
use anydb_spi_worker::WorkerResult;

use super::wrapper::wrapper_source;
use crate::ffi::AW_MODULE_DATA;
use crate::ffi::AW_MODULE_ESM;
use crate::ffi::AW_MODULE_JSON;
use crate::ffi::AW_MODULE_TEXT;
use crate::ffi::AW_MODULE_WASM;
use crate::ffi::AwBucketBinding;
use crate::ffi::AwBundle;
use crate::ffi::AwDbBinding;
use crate::ffi::AwEmailBinding;
use crate::ffi::AwEnvVar;
use crate::ffi::AwHeader;
use crate::ffi::AwModule;
use crate::ffi::AwRequest;

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(super) struct CacheKey {
    pub tenant_id: TenantId,
    pub module: Box<str>,
    pub version: Box<str>,
}

pub(super) struct OwnedBundle {
    _strings: Vec<CString>,
    _modules: Vec<AwModule>,
    _env: Vec<AwEnvVar>,
    _db: Vec<AwDbBinding>,
    _bucket: Vec<AwBucketBinding>,
    _email: Vec<AwEmailBinding>,
    _email_names: Vec<CString>,
    _email_domains: Vec<Vec<CString>>,
    _email_domain_ptrs: Vec<Vec<*const c_char>>,
    _flags: Vec<*const c_char>,
    _wrapper: Vec<u8>,
    pub(super) bundle: AwBundle,
}

pub(super) fn cstring(text: &str) -> CString {
    CString::new(text).unwrap_or_default()
}

fn chunk_kind(kind: WorkerChunkKind) -> u8 {
    match kind {
        WorkerChunkKind::Esm => AW_MODULE_ESM,
        WorkerChunkKind::Wasm => AW_MODULE_WASM,
        WorkerChunkKind::Text => AW_MODULE_TEXT,
        WorkerChunkKind::Data => AW_MODULE_DATA,
        WorkerChunkKind::Json => AW_MODULE_JSON,
    }
}

pub(super) fn bundle_key(bundle: &WorkerBundle) -> WorkerResult<CacheKey> {
    let version = bundle.path.version.as_deref().ok_or_else(|| {
        WorkerErr::Bundle(Box::from("immutable worker bundle requires version_etag"))
    })?;
    if version.is_empty() {
        return Err(WorkerErr::Bundle(Box::from("empty version_etag")));
    }
    Ok(CacheKey {
        tenant_id: bundle.path.tenant_id,
        module: bundle.path.module.clone(),
        version: Box::from(version),
    })
}

pub(super) fn build_bundle(bundle: &WorkerBundle) -> WorkerResult<OwnedBundle> {
    let key = bundle_key(bundle)?;
    let wrapper_name = "__anydb_entry__.js";
    let wrapper_bytes = wrapper_source(&bundle.entry, &bundle.email_binding_li).into_bytes();
    let mut strings: Vec<CString> = vec![
        cstring(&key.module),
        cstring(&key.version),
        cstring(&bundle.compat_date),
        cstring(wrapper_name),
    ];
    let mut flags: Vec<*const c_char> = Vec::new();
    for flag in &bundle.compat_flag_li {
        let c = cstring(flag);
        flags.push(c.as_ptr());
        strings.push(c);
    }
    let mut modules: Vec<AwModule> = Vec::new();
    let mut names = Vec::new();
    for chunk in &bundle.chunk_li {
        let name = cstring(&chunk.path);
        modules.push(AwModule {
            name: name.as_ptr(),
            body: if chunk.data.is_empty() {
                ptr::null()
            } else {
                chunk.data.as_ptr()
            },
            body_len: chunk.data.len(),
            kind: chunk_kind(chunk.kind),
            reserved: [0; 3],
        });
        names.push(name);
    }
    let wrapper_c = cstring(wrapper_name);
    modules.push(AwModule {
        name: wrapper_c.as_ptr(),
        body: wrapper_bytes.as_ptr(),
        body_len: wrapper_bytes.len(),
        kind: AW_MODULE_ESM,
        reserved: [0; 3],
    });
    names.push(wrapper_c);
    strings.extend(names);

    let mut env = Vec::new();
    let mut env_names = Vec::new();
    let mut env_values = Vec::new();
    for (name, value) in &bundle.env_var_li {
        let cname = cstring(name);
        let cval = cstring(value);
        env.push(AwEnvVar {
            name: cname.as_ptr(),
            value: cval.as_ptr(),
        });
        env_names.push(cname);
        env_values.push(cval);
    }
    strings.extend(env_names);
    strings.extend(env_values);

    let mut db = Vec::new();
    let mut db_names = Vec::new();
    let mut db_databases = Vec::new();
    for spec in &bundle.db_binding_li {
        let cname = cstring(&spec.binding);
        let cdb = cstring(&spec.db_name);
        db.push(AwDbBinding {
            binding: cname.as_ptr(),
            tenant_id: spec.tenant_id.into(),
            db_name: cdb.as_ptr(),
            read_only: u8::from(spec.read_only),
            reserved: [0; 7],
        });
        db_names.push(cname);
        db_databases.push(cdb);
    }
    strings.extend(db_names);
    strings.extend(db_databases);

    let mut bucket = Vec::new();
    let mut bucket_names = Vec::new();
    let mut bucket_prefix = Vec::new();
    for spec in &bundle.bucket_binding_li {
        let cname = cstring(&spec.binding);
        let cprefix = cstring(&spec.prefix);
        bucket.push(AwBucketBinding {
            binding: cname.as_ptr(),
            tenant_id: spec.tenant_id.into(),
            prefix: cprefix.as_ptr(),
            read_only: u8::from(spec.read_only),
            reserved: [0; 7],
        });
        bucket_names.push(cname);
        bucket_prefix.push(cprefix);
    }
    strings.extend(bucket_names);
    strings.extend(bucket_prefix);

    let mut email = Vec::new();
    let mut email_names: Vec<CString> = Vec::new();
    let mut email_domains: Vec<Vec<CString>> = Vec::new();
    let mut email_domain_ptrs: Vec<Vec<*const c_char>> = Vec::new();
    for spec in &bundle.email_binding_li {
        let cname = cstring(&spec.binding);
        let domains: Vec<CString> = spec
            .allow_domain_li
            .iter()
            .map(|domain| cstring(domain))
            .collect();
        let ptrs: Vec<*const c_char> = domains.iter().map(|domain| domain.as_ptr()).collect();
        email.push(AwEmailBinding {
            binding: cname.as_ptr(),
            tenant_id: key.tenant_id.into(),
            allow_domains: if ptrs.is_empty() {
                ptr::null()
            } else {
                ptrs.as_ptr()
            },
            allow_domain_count: ptrs.len(),
            max_send_per_call: spec.max_send_per_call,
            reserved: 0,
        });
        email_names.push(cname);
        email_domains.push(domains);
        email_domain_ptrs.push(ptrs);
    }

    let aw = AwBundle {
        tenant_id: key.tenant_id.into(),
        module_name: strings[0].as_ptr(),
        version_etag: strings[1].as_ptr(),
        compat_date: strings[2].as_ptr(),
        compat_flags: if flags.is_empty() {
            ptr::null()
        } else {
            flags.as_ptr()
        },
        compat_flag_count: flags.len(),
        entry_module: strings[3].as_ptr(),
        modules: if modules.is_empty() {
            ptr::null()
        } else {
            modules.as_ptr()
        },
        module_count: modules.len(),
        memory_limit_bytes: bundle.quota.max_mem_byte as u64,
        env_vars: if env.is_empty() {
            ptr::null()
        } else {
            env.as_ptr()
        },
        env_var_count: env.len(),
        db_bindings: if db.is_empty() {
            ptr::null()
        } else {
            db.as_ptr()
        },
        db_binding_count: db.len(),
        bucket_bindings: if bucket.is_empty() {
            ptr::null()
        } else {
            bucket.as_ptr()
        },
        bucket_binding_count: bucket.len(),
        email_bindings: if email.is_empty() {
            ptr::null()
        } else {
            email.as_ptr()
        },
        email_binding_count: email.len(),
    };
    Ok(OwnedBundle {
        _strings: strings,
        _modules: modules,
        _env: env,
        _db: db,
        _bucket: bucket,
        _email: email,
        _email_names: email_names,
        _email_domains: email_domains,
        _email_domain_ptrs: email_domain_ptrs,
        _flags: flags,
        _wrapper: wrapper_bytes,
        bundle: aw,
    })
}

pub(super) fn build_request(
    req: &WorkerReq,
) -> WorkerResult<(Vec<CString>, Vec<AwHeader>, AwRequest)> {
    let mut strings = vec![cstring(req.method.as_str()), cstring(&req.url)];
    let mut headers = Vec::new();
    for HeaderItem { name, val } in &req.header_li {
        let cname = cstring(name);
        let cval = cstring(val);
        headers.push(AwHeader {
            name: cname.as_ptr(),
            value: cval.as_ptr(),
        });
        strings.push(cname);
        strings.push(cval);
    }
    let request = AwRequest {
        method: strings[0].as_ptr(),
        url: strings[1].as_ptr(),
        headers: if headers.is_empty() {
            ptr::null()
        } else {
            headers.as_ptr()
        },
        header_count: headers.len(),
        body: if req.body.is_empty() {
            ptr::null()
        } else {
            req.body.as_ptr()
        },
        body_len: req.body.len(),
    };
    Ok((strings, headers, request))
}
