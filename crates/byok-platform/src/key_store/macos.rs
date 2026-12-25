//! Generic passwords of a keychain file. The newer data protection keychain refuses a program
//! without a provisioning profile, which an executable outside an app bundle cannot have.
//!
//! The first use loads the framework. A program that is linked to it gets one more environment
//! variable at its start, and a worker would hand that to its agent.

#![allow(unsafe_code, non_snake_case, non_upper_case_globals)]

use super::KeyStoreError;
use std::ffi::{CStr, CString, c_char, c_void};
use std::fmt;
use std::io;
use std::os::unix::ffi::OsStrExt;
use std::path::Path;
use std::process::{Command, Stdio};
use std::ptr;
use std::sync::{Mutex, MutexGuard, OnceLock, PoisonError};
use std::thread;
use std::time::{Duration, Instant};

type Ref = *const c_void;
type Index = isize;

const SECURITY: &CStr = c"/System/Library/Frameworks/Security.framework/Security";

/// Declares what this module takes from the framework: tables by their address, constant objects by
/// their value, and functions.
macro_rules! framework {
    (
        tables { $($table:ident)* }
        objects { $($object:ident)* }
        $(fn $function:ident($($argument:ty),*) $(-> $result:ty)?;)*
    ) => {
        struct Framework {
            $($table: Ref,)*
            $($object: Ref,)*
            $($function: unsafe extern "C" fn($($argument),*) $(-> $result)?,)*
        }

        impl Framework {
            fn load() -> Option<Self> {
                // SAFETY: the path ends with NUL. The library is never unloaded.
                let library = unsafe { libc::dlopen(SECURITY.as_ptr(), libc::RTLD_LAZY) };
                if library.is_null() {
                    return None;
                }
                // It also searches the libraries that this one needs, such as Core Foundation.
                let find = |name: &'static str| {
                    // SAFETY: a live library, and `name` ends with NUL.
                    let symbol = unsafe { libc::dlsym(library, name.as_ptr().cast()) };
                    (!symbol.is_null()).then_some(symbol)
                };
                Some(Self {
                    $($table: find(concat!(stringify!($table), "\0"))?,)*
                    // SAFETY: the symbol is a variable of this type, and never changes.
                    $($object: unsafe {
                        *find(concat!(stringify!($object), "\0"))?.cast::<Ref>()
                    },)*
                    // SAFETY: the symbol is a function of this type in the headers of the system.
                    $($function: unsafe {
                        std::mem::transmute::<
                            *mut c_void,
                            unsafe extern "C" fn($($argument),*) $(-> $result)?,
                        >(find(concat!(stringify!($function), "\0"))?)
                    },)*
                })
            }
        }
    };
}

framework! {
    tables {
        kCFTypeArrayCallBacks
        kCFTypeDictionaryKeyCallBacks
        kCFTypeDictionaryValueCallBacks
    }
    objects {
        kCFBooleanTrue
        kSecClass
        kSecClassGenericPassword
        kSecAttrService
        kSecAttrAccount
        kSecValueData
        kSecReturnData
        kSecUseKeychain
        kSecMatchSearchList
    }
    fn CFRelease(Ref);
    fn CFStringCreateWithBytes(Ref, *const u8, Index, u32, u8) -> Ref;
    fn CFDataCreate(Ref, *const u8, Index) -> Ref;
    fn CFDataGetBytePtr(Ref) -> *const u8;
    fn CFDataGetLength(Ref) -> Index;
    fn CFArrayCreate(Ref, *const Ref, Index, Ref) -> Ref;
    fn CFDictionaryCreate(Ref, *const Ref, *const Ref, Index, Ref, Ref) -> Ref;
    fn SecItemCopyMatching(Ref, *mut Ref) -> i32;
    fn SecItemAdd(Ref, *mut Ref) -> i32;
    fn SecItemUpdate(Ref, Ref) -> i32;
    fn SecItemDelete(Ref) -> i32;
    fn SecKeychainCopyDefault(*mut Ref) -> i32;
    fn SecKeychainOpen(*const c_char, *mut Ref) -> i32;
    fn SecKeychainGetStatus(Ref, *mut u32) -> i32;
    fn SecKeychainGetUserInteractionAllowed(*mut u8) -> i32;
    fn SecKeychainSetUserInteractionAllowed(u8) -> i32;
}

// SAFETY: constants of the system and functions that any thread may call.
unsafe impl Send for Framework {}
// SAFETY: as above.
unsafe impl Sync for Framework {}

fn framework() -> Result<&'static Framework, KeyStoreError> {
    static FRAMEWORK: OnceLock<Option<Framework>> = OnceLock::new();
    let framework = FRAMEWORK.get_or_init(Framework::load).as_ref();
    framework.ok_or(KeyStoreError::Unavailable("no Security framework"))
}

const UTF8: u32 = 0x0800_0100;

const errSecAuthFailed: i32 = -25293;
const errSecNoSuchKeychain: i32 = -25294;
const errSecItemNotFound: i32 = -25300;
const errSecNoDefaultKeychain: i32 = -25307;
const errSecInteractionNotAllowed: i32 = -25308;
const errSecInteractionRequired: i32 = -25315;

fn check(status: i32) -> Result<(), KeyStoreError> {
    match status {
        0 => Ok(()),
        errSecNoSuchKeychain => Err(KeyStoreError::Unavailable("the keychain does not exist")),
        errSecNoDefaultKeychain => Err(KeyStoreError::Unavailable(
            "the user has no default keychain",
        )),
        // With `SecKeychainSetUserInteractionAllowed(0)`, macOS 26 returns `errSecAuthFailed`
        // (-25293) instead of `errSecInteractionNotAllowed` (-25308) on a locked keychain.
        errSecAuthFailed | errSecInteractionNotAllowed | errSecInteractionRequired => {
            Err(KeyStoreError::NeedsUser)
        }
        _ => Err(KeyStoreError::System(status)),
    }
}

impl Framework {
    fn own(&'static self, object: Ref) -> Owned {
        assert!(!object.is_null(), "Core Foundation is out of memory");
        Owned(object, self)
    }

    fn string(&'static self, text: &str) -> Owned {
        let (bytes, length) = (text.as_ptr(), text.len() as Index);
        // SAFETY: the bytes live through the call, which copies them. A `str` is valid UTF-8.
        self.own(unsafe { (self.CFStringCreateWithBytes)(ptr::null(), bytes, length, UTF8, 0) })
    }

    fn data(&'static self, bytes: &[u8]) -> Owned {
        // SAFETY: the bytes live through the call, which copies them.
        self.own(unsafe { (self.CFDataCreate)(ptr::null(), bytes.as_ptr(), bytes.len() as Index) })
    }

    fn array(&'static self, value: &Owned) -> Owned {
        // SAFETY: one live object, and the callbacks that make the array retain it.
        self.own(unsafe {
            (self.CFArrayCreate)(ptr::null(), &value.0, 1, self.kCFTypeArrayCallBacks)
        })
    }

    fn dictionary(&'static self, entries: &[(Ref, Ref)]) -> Owned {
        let (keys, values): (Vec<Ref>, Vec<Ref>) = entries.iter().copied().unzip();
        // SAFETY: as many live keys as values, and the callbacks that make the dictionary retain
        // them.
        self.own(unsafe {
            (self.CFDictionaryCreate)(
                ptr::null(),
                keys.as_ptr(),
                values.as_ptr(),
                entries.len() as Index,
                self.kCFTypeDictionaryKeyCallBacks,
                self.kCFTypeDictionaryValueCallBacks,
            )
        })
    }
}

/// A Core Foundation object with one reference that this value owns.
struct Owned(Ref, &'static Framework);

impl Drop for Owned {
    fn drop(&mut self) {
        // SAFETY: this value owns one reference and releases it once.
        unsafe { (self.1.CFRelease)(self.0) }
    }
}

/// While it lives, this process opens no keychain dialog. The switch belongs to the process, so
/// two of these must not overlap.
struct Quiet {
    framework: &'static Framework,
    before: u8,
    _turn: MutexGuard<'static, ()>,
}

impl Quiet {
    fn new(framework: &'static Framework) -> Result<Self, KeyStoreError> {
        static TURN: Mutex<()> = Mutex::new(());
        let _turn = TURN.lock().unwrap_or_else(PoisonError::into_inner);
        let mut before = 1;
        // SAFETY: the pointer lives through the call.
        check(unsafe { (framework.SecKeychainGetUserInteractionAllowed)(&mut before) })?;
        // SAFETY: the call takes no pointer.
        check(unsafe { (framework.SecKeychainSetUserInteractionAllowed)(0) })?;
        Ok(Self {
            framework,
            before,
            _turn,
        })
    }
}

impl Drop for Quiet {
    fn drop(&mut self) {
        // SAFETY: the call takes no pointer.
        unsafe { (self.framework.SecKeychainSetUserInteractionAllowed)(self.before) };
    }
}

/// The path of a keychain file, or `None` for the default keychain. Each call opens it again, so
/// that the store holds no object of the system.
pub(super) struct Store {
    framework: &'static Framework,
    file: Option<CString>,
}

impl fmt::Debug for Store {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("Store").field(&self.file).finish()
    }
}

impl Store {
    pub fn open() -> Result<Self, KeyStoreError> {
        Self::checked(None)
    }

    pub fn open_file(path: &Path) -> Result<Self, KeyStoreError> {
        let path = CString::new(path.as_os_str().as_bytes()).map_err(|_| KeyStoreError::Name)?;
        Self::checked(Some(path))
    }

    fn checked(file: Option<CString>) -> Result<Self, KeyStoreError> {
        let framework = framework()?;
        let store = Self { framework, file };
        store.keychain()?;
        Ok(store)
    }

    /// Searching all keychains would answer "absent" when the user has none. So every call names
    /// one, and it has to exist.
    fn keychain(&self) -> Result<Owned, KeyStoreError> {
        let mut keychain = ptr::null();
        // SAFETY: the path ends with NUL, and the pointers live through the call.
        check(unsafe {
            match self.file.as_deref().map(CStr::as_ptr) {
                Some(path) => (self.framework.SecKeychainOpen)(path, &mut keychain),
                None => (self.framework.SecKeychainCopyDefault)(&mut keychain),
            }
        })?;
        let keychain = self.framework.own(keychain);
        let mut status = 0;
        // SAFETY: a live keychain, and the pointer lives through the call.
        check(unsafe { (self.framework.SecKeychainGetStatus)(keychain.0, &mut status) })?;
        Ok(keychain)
    }

    /// Calls `call` with what identifies the item, and more. `scope` names the one keychain.
    fn with_item<T>(
        &self,
        name: &str,
        scope: Scope,
        more: &[(Ref, Ref)],
        call: impl FnOnce(Ref) -> T,
    ) -> Result<T, KeyStoreError> {
        let api = self.framework;
        let _quiet = Quiet::new(api)?;
        let keychain = self.keychain()?;
        let service = api.string(name);
        let account = api.string("byok");
        let list = api.array(&keychain);
        let mut entries = vec![
            (api.kSecClass, api.kSecClassGenericPassword),
            (api.kSecAttrService, service.0),
            (api.kSecAttrAccount, account.0),
            match scope {
                Scope::Search => (api.kSecMatchSearchList, list.0),
                Scope::Add => (api.kSecUseKeychain, keychain.0),
            },
        ];
        entries.extend_from_slice(more);
        Ok(call(api.dictionary(&entries).0))
    }

    pub fn read(&self, name: &str) -> Result<Option<Vec<u8>>, KeyStoreError> {
        let mut found = ptr::null();
        let api = self.framework;
        let want = (api.kSecReturnData, api.kCFBooleanTrue);
        let status = self.with_item(name, Scope::Search, &[want], |query| {
            // SAFETY: a live dictionary, and the pointer lives through the call.
            unsafe { (api.SecItemCopyMatching)(query, &mut found) }
        })?;
        if status == errSecItemNotFound {
            return Ok(None);
        }
        check(status)?;
        // Another program may have written an item without data, which gives a null here.
        if found.is_null() {
            return Ok(Some(Vec::new()));
        }
        let data = api.own(found);
        // SAFETY: the query asked for data, so this is a `CFData` that lives through the copy. Its
        // pointer may be null only when the length is 0.
        Ok(Some(unsafe {
            match (api.CFDataGetLength)(data.0) as usize {
                0 => Vec::new(),
                length => {
                    std::slice::from_raw_parts((api.CFDataGetBytePtr)(data.0), length).to_vec()
                }
            }
        }))
    }

    pub fn write(&self, name: &str, secret: &[u8]) -> Result<(), KeyStoreError> {
        let api = self.framework;
        let data = api.data(secret);
        let value = (api.kSecValueData, data.0);
        let change = api.dictionary(&[value]);
        let status = self.with_item(name, Scope::Search, &[], |query| {
            // SAFETY: two live dictionaries.
            unsafe { (api.SecItemUpdate)(query, change.0) }
        })?;
        if status != errSecItemNotFound {
            return check(status);
        }
        check(self.with_item(name, Scope::Add, &[value], |item| {
            // SAFETY: a live dictionary, and the call may be told that no result is wanted.
            unsafe { (api.SecItemAdd)(item, ptr::null_mut()) }
        })?)
    }

    pub fn delete(&self, name: &str) -> Result<(), KeyStoreError> {
        let status = self.with_item(name, Scope::Search, &[], |query| {
            // SAFETY: a live dictionary.
            unsafe { (self.framework.SecItemDelete)(query) }
        })?;
        if status == errSecItemNotFound {
            return Ok(());
        }
        check(status)
    }
}

#[derive(Clone, Copy)]
enum Scope {
    Search,
    Add,
}

const SECURITY_PROGRAM: &str = "/usr/bin/security";
const SECURITY_ITEM_NOT_FOUND: i32 = 44;
const SECURITY_TIMEOUT: Duration = Duration::from_secs(10);
const SECURITY_POLL: Duration = Duration::from_millis(10);

pub(super) fn delete_scoped_generic_passwords(service: &str) -> Result<usize, KeyStoreError> {
    delete_service_with(
        Path::new(SECURITY_PROGRAM),
        service,
        SECURITY_TIMEOUT,
        super::KEYCHAIN_DELETE_MAX,
    )
}

/// Removes up to `max` generic password items matching `service` without a shell or captured output.
pub(super) fn delete_service_with(
    program: &Path,
    service: &str,
    timeout: Duration,
    max: usize,
) -> Result<usize, KeyStoreError> {
    let mut deleted = 0;
    for _ in 0..max {
        let mut child = Command::new(program)
            .args(["delete-generic-password", "-s", service])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .map_err(|error| {
                if error.kind() == io::ErrorKind::NotFound {
                    KeyStoreError::Unavailable("macOS security tool is missing")
                } else {
                    KeyStoreError::System(error.raw_os_error().unwrap_or(libc::EIO))
                }
            })?;
        let deadline = Instant::now() + timeout;
        let status = loop {
            match child.try_wait() {
                Ok(Some(status)) => break status,
                Ok(None) if Instant::now() >= deadline => {
                    let _ = child.kill();
                    let _ = child.wait();
                    return Err(KeyStoreError::TimedOut);
                }
                Ok(None) => thread::sleep(SECURITY_POLL),
                Err(error) => {
                    let _ = child.kill();
                    let _ = child.wait();
                    return Err(KeyStoreError::System(
                        error.raw_os_error().unwrap_or(libc::EIO),
                    ));
                }
            }
        };
        if status.success() {
            deleted += 1;
        } else if status.code() == Some(SECURITY_ITEM_NOT_FOUND) {
            break;
        } else {
            return Err(KeyStoreError::System(status.code().unwrap_or(-1)));
        }
    }
    Ok(deleted)
}
