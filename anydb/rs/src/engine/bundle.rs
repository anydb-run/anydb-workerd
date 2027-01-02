use std::ffi::CString;
use std::ffi::c_char;
use std::ptr;

use anydb_spi_type::TenantId;
use anydb_spi_worker::HeaderItem;
use anydb_spi_worker::WorkerBindingSpec;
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
use crate::ffi::AW_SERVICE_BUCKET;
use crate::ffi::AW_SERVICE_EMAIL_READ;
use crate::ffi::AW_SERVICE_EMAIL_SEND;
use crate::ffi::AW_SERVICE_SQL;
use crate::ffi::AW_SERVICE_VALKEY;
use crate::ffi::AwBundle;
use crate::ffi::AwEnvVar;
use crate::ffi::AwHeader;
use crate::ffi::AwModule;
use crate::ffi::AwRequest;
use crate::ffi::AwServiceBinding;

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(super) struct CacheKey {
    pub tenant_id: TenantId,
    pub module: Box<str>,
    pub version: Box<str>,
}

pub(super) struct OwnedBundle {
    _strings: Vec<CString>,
    _blobs: Vec<Vec<u8>>,
    _modules: Vec<AwModule>,
    _env: Vec<AwEnvVar>,
    _bindings: Vec<AwServiceBinding>,
    _flags: Vec<*const c_char>,
    _wrapper: Vec<u8>,
    pub(super) bundle: AwBundle,
}

pub(super) fn try_cstring(text: &str) -> WorkerResult<CString> {
    CString::new(text).map_err(|err| {
        WorkerErr::Bundle(
            format!(
                "interior NUL byte at offset {} in FFI string",
                err.nul_position()
            )
            .into_boxed_str(),
        )
    })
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

fn encode_domain_blob(domains: &[Box<str>]) -> WorkerResult<Vec<u8>> {
    if domains.is_empty() {
        return Ok(Vec::new());
    }
    let mut out = Vec::with_capacity(domains.len() * 16);
    for domain in domains {
        let len = u32::try_from(domain.len()).map_err(|_| {
            WorkerErr::Bundle(Box::from("email allow_domain entry exceeds u32::MAX bytes"))
        })?;
        let slice_len = usize::try_from(len).map_err(|_| {
            WorkerErr::Bundle(Box::from(
                "email allow_domain entry exceeds usize::MAX bytes",
            ))
        })?;
        out.extend_from_slice(&len.to_le_bytes());
        out.extend_from_slice(&domain.as_bytes()[..slice_len]);
    }
    Ok(out)
}

fn push_binding(
    bindings: &mut Vec<AwServiceBinding>,
    strings: &mut Vec<CString>,
    blobs: &mut Vec<Vec<u8>>,
    spec: WorkerBindingSpec,
) -> WorkerResult<()> {
    match spec {
        WorkerBindingSpec::Sql(s) => {
            let cname = try_cstring(&s.binding)?;
            let ctarget = try_cstring(&s.db_name)?;
            bindings.push(AwServiceBinding {
                kind: AW_SERVICE_SQL,
                flags: 0,
                binding: cname.as_ptr(),
                tenant_id: s.tenant_id.into(),
                resource_id: 0,
                target: ctarget.as_ptr(),
                extra_blob: ptr::null(),
                extra_len: 0,
                read_only: u8::from(s.read_only),
                reserved: [0; 7],
            });
            strings.push(cname);
            strings.push(ctarget);
        }
        WorkerBindingSpec::Bucket(b) => {
            let cname = try_cstring(&b.binding)?;
            let ctarget = try_cstring(&b.prefix)?;
            bindings.push(AwServiceBinding {
                kind: AW_SERVICE_BUCKET,
                flags: 0,
                binding: cname.as_ptr(),
                tenant_id: b.tenant_id.into(),
                resource_id: 0,
                target: ctarget.as_ptr(),
                extra_blob: ptr::null(),
                extra_len: 0,
                read_only: u8::from(b.read_only),
                reserved: [0; 7],
            });
            strings.push(cname);
            strings.push(ctarget);
        }
        WorkerBindingSpec::Email { tenant_id, spec: e } => {
            let cname = try_cstring(&e.binding)?;
            let ctarget = try_cstring("")?;
            let blob = encode_domain_blob(&e.allow_domain_li)?;
            let (blob_ptr, blob_len) = if blob.is_empty() {
                (ptr::null(), 0)
            } else {
                (blob.as_ptr(), blob.len())
            };
            bindings.push(AwServiceBinding {
                kind: AW_SERVICE_EMAIL_SEND,
                flags: e.max_send_per_call,
                binding: cname.as_ptr(),
                tenant_id: tenant_id.into(),
                resource_id: u64::from(e.max_send_per_call),
                target: ctarget.as_ptr(),
                extra_blob: blob_ptr,
                extra_len: blob_len,
                read_only: 0,
                reserved: [0; 7],
            });
            strings.push(cname);
            strings.push(ctarget);
            if !blob.is_empty() {
                blobs.push(blob);
            }
        }
        WorkerBindingSpec::Valkey(v) => {
            let cname = try_cstring(&v.binding)?;
            let ctarget = try_cstring(&v.prefix)?;
            bindings.push(AwServiceBinding {
                kind: AW_SERVICE_VALKEY,
                flags: u32::from(v.allow_script),
                binding: cname.as_ptr(),
                tenant_id: v.tenant_id.into(),
                resource_id: v.db,
                target: ctarget.as_ptr(),
                extra_blob: ptr::null(),
                extra_len: 0,
                read_only: u8::from(v.read_only),
                reserved: [0; 7],
            });
            strings.push(cname);
            strings.push(ctarget);
        }
    }
    Ok(())
}

pub(super) fn build_bundle(bundle: &WorkerBundle) -> WorkerResult<OwnedBundle> {
    let key = bundle_key(bundle)?;
    try_cstring(&bundle.entry)?;
    let wrapper_name = "__anydb_entry__.js";
    let wrapper_bytes = wrapper_source(&bundle.entry, &bundle.email_binding_li).into_bytes();
    let mut strings: Vec<CString> = vec![
        try_cstring(&key.module)?,
        try_cstring(&key.version)?,
        try_cstring(&bundle.compat_date)?,
        try_cstring(wrapper_name)?,
    ];
    let mut blobs = Vec::new();
    let mut flags: Vec<*const c_char> = Vec::new();
    for flag in &bundle.compat_flag_li {
        let c = try_cstring(flag)?;
        flags.push(c.as_ptr());
        strings.push(c);
    }
    let mut modules: Vec<AwModule> = Vec::new();
    for chunk in &bundle.chunk_li {
        let name = try_cstring(&chunk.path)?;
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
        strings.push(name);
    }
    let wrapper_c = try_cstring(wrapper_name)?;
    modules.push(AwModule {
        name: wrapper_c.as_ptr(),
        body: wrapper_bytes.as_ptr(),
        body_len: wrapper_bytes.len(),
        kind: AW_MODULE_ESM,
        reserved: [0; 3],
    });
    strings.push(wrapper_c);

    let mut env = Vec::new();
    for (name, value) in &bundle.env_var_li {
        let cname = try_cstring(name)?;
        let cval = try_cstring(value)?;
        env.push(AwEnvVar {
            name: cname.as_ptr(),
            value: cval.as_ptr(),
        });
        strings.push(cname);
        strings.push(cval);
    }

    let mut bindings = Vec::new();
    for spec in bundle.all_bindings() {
        push_binding(&mut bindings, &mut strings, &mut blobs, spec)?;
    }
    let email_raw_name = try_cstring("__anydb_email_raw__")?;
    let email_raw_target = try_cstring("")?;
    bindings.push(AwServiceBinding {
        kind: AW_SERVICE_EMAIL_READ,
        flags: 0,
        binding: email_raw_name.as_ptr(),
        tenant_id: key.tenant_id.into(),
        resource_id: 0,
        target: email_raw_target.as_ptr(),
        extra_blob: ptr::null(),
        extra_len: 0,
        read_only: 1,
        reserved: [0; 7],
    });
    strings.push(email_raw_name);
    strings.push(email_raw_target);

    let memory_limit_bytes = u64::try_from(bundle.quota.max_mem_byte)
        .map_err(|_| WorkerErr::Bundle(Box::from("quota.max_mem_byte exceeds u64::MAX")))?;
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
        memory_limit_bytes,
        env_vars: if env.is_empty() {
            ptr::null()
        } else {
            env.as_ptr()
        },
        env_var_count: env.len(),
        bindings: if bindings.is_empty() {
            ptr::null()
        } else {
            bindings.as_ptr()
        },
        binding_count: bindings.len(),
    };
    Ok(OwnedBundle {
        _strings: strings,
        _blobs: blobs,
        _modules: modules,
        _env: env,
        _bindings: bindings,
        _flags: flags,
        _wrapper: wrapper_bytes,
        bundle: aw,
    })
}

pub(super) struct OwnedRequest {
    _strings: Vec<CString>,
    _headers: Vec<AwHeader>,
    pub(super) request: AwRequest,
}

pub(super) fn build_request(req: &WorkerReq) -> WorkerResult<OwnedRequest> {
    let mut strings = vec![try_cstring(req.method.as_str())?, try_cstring(&req.url)?];
    let mut headers = Vec::with_capacity(req.header_li.len());
    for HeaderItem { name, val } in &req.header_li {
        let cname = try_cstring(name)?;
        let cval = try_cstring(val)?;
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
    Ok(OwnedRequest {
        _strings: strings,
        _headers: headers,
        request,
    })
}
