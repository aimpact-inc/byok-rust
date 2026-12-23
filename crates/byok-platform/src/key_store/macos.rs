//! Generic passwords of a keychain file. The newer data protection keychain refuses a program
//! without a provisioning profile, which an executable outside an app bundle cannot have.

#![allow(unsafe_code, non_upper_case_globals)]

use super::KeyStoreError;
use std::ffi::{CStr, CString, c_char, c_void};
use std::os::unix::ffi::OsStrExt;
use std::path::Path;
use std::ptr;
use std::sync::{Mutex, MutexGuard, PoisonError};

type Ref = *const c_void;
type Index = isize;

#[link(name = "CoreFoundation", kind = "framework")]
unsafe extern "C" {
    static kCFBooleanTrue: Ref;
    static kCFTypeArrayCallBacks: c_void;
    static kCFTypeDictionaryKeyCallBacks: c_void;
    static kCFTypeDictionaryValueCallBacks: c_void;

    fn CFRelease(object: Ref);
    fn CFStringCreateWithBytes(
        allocator: Ref,
        bytes: *const u8,
        length: Index,
        encoding: u32,
        external: u8,
    ) -> Ref;
    fn CFDataCreate(allocator: Ref, bytes: *const u8, length: Index) -> Ref;
    fn CFDataGetBytePtr(data: Ref) -> *const u8;
    fn CFDataGetLength(data: Ref) -> Index;
    fn CFArrayCreate(
        allocator: Ref,
        values: *const Ref,
        count: Index,
        callbacks: *const c_void,
    ) -> Ref;
    fn CFDictionaryCreate(
        allocator: Ref,
        keys: *const Ref,
        values: *const Ref,
        count: Index,
        key_callbacks: *const c_void,
        value_callbacks: *const c_void,
    ) -> Ref;
}

#[link(name = "Security", kind = "framework")]
unsafe extern "C" {
    static kSecClass: Ref;
    static kSecClassGenericPassword: Ref;
    static kSecAttrService: Ref;
    static kSecAttrAccount: Ref;
    static kSecValueData: Ref;
    static kSecReturnData: Ref;
    static kSecUseKeychain: Ref;
    static kSecMatchSearchList: Ref;

    fn SecItemCopyMatching(query: Ref, result: *mut Ref) -> i32;
    fn SecItemAdd(attributes: Ref, result: *mut Ref) -> i32;
    fn SecItemUpdate(query: Ref, attributes: Ref) -> i32;
    fn SecItemDelete(query: Ref) -> i32;
    fn SecKeychainCopyDefault(keychain: *mut Ref) -> i32;
    fn SecKeychainOpen(path: *const c_char, keychain: *mut Ref) -> i32;
    fn SecKeychainGetStatus(keychain: Ref, status: *mut u32) -> i32;
    fn SecKeychainGetUserInteractionAllowed(allowed: *mut u8) -> i32;
    fn SecKeychainSetUserInteractionAllowed(allowed: u8) -> i32;
}

const UTF8: u32 = 0x0800_0100;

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
        errSecInteractionNotAllowed | errSecInteractionRequired => Err(KeyStoreError::NeedsUser),
        _ => Err(KeyStoreError::System(status)),
    }
}

/// A Core Foundation object with one reference that this value owns.
struct Owned(Ref);

impl Owned {
    fn new(object: Ref) -> Self {
        assert!(!object.is_null(), "Core Foundation is out of memory");
        Self(object)
    }

    fn string(text: &str) -> Self {
        // SAFETY: the bytes live through the call, which copies them. A `str` is valid UTF-8.
        Self::new(unsafe {
            CFStringCreateWithBytes(ptr::null(), text.as_ptr(), text.len() as Index, UTF8, 0)
        })
    }

    fn data(bytes: &[u8]) -> Self {
        // SAFETY: the bytes live through the call, which copies them.
        Self::new(unsafe { CFDataCreate(ptr::null(), bytes.as_ptr(), bytes.len() as Index) })
    }

    fn array(value: &Self) -> Self {
        // SAFETY: one live object, and the callbacks that make the array retain it.
        Self::new(unsafe {
            CFArrayCreate(ptr::null(), &value.0, 1, &raw const kCFTypeArrayCallBacks)
        })
    }

    fn dictionary(entries: &[(Ref, Ref)]) -> Self {
        let (keys, values): (Vec<Ref>, Vec<Ref>) = entries.iter().copied().unzip();
        // SAFETY: as many live keys as values, and the callbacks that make the dictionary retain
        // them.
        Self::new(unsafe {
            CFDictionaryCreate(
                ptr::null(),
                keys.as_ptr(),
                values.as_ptr(),
                entries.len() as Index,
                &raw const kCFTypeDictionaryKeyCallBacks,
                &raw const kCFTypeDictionaryValueCallBacks,
            )
        })
    }
}

impl Drop for Owned {
    fn drop(&mut self) {
        // SAFETY: this value owns one reference and releases it once.
        unsafe { CFRelease(self.0) }
    }
}

/// While it lives, this process opens no keychain dialog. The switch belongs to the process, so
/// two of these must not overlap.
struct Quiet {
    before: u8,
    _turn: MutexGuard<'static, ()>,
}

impl Quiet {
    fn new() -> Result<Self, KeyStoreError> {
        static TURN: Mutex<()> = Mutex::new(());
        let _turn = TURN.lock().unwrap_or_else(PoisonError::into_inner);
        let mut before = 1;
        // SAFETY: the pointer lives through the call.
        check(unsafe { SecKeychainGetUserInteractionAllowed(&mut before) })?;
        // SAFETY: the call takes no pointer.
        check(unsafe { SecKeychainSetUserInteractionAllowed(0) })?;
        Ok(Self { before, _turn })
    }
}

impl Drop for Quiet {
    fn drop(&mut self) {
        // SAFETY: the call takes no pointer.
        unsafe { SecKeychainSetUserInteractionAllowed(self.before) };
    }
}

/// The path of a keychain file, or `None` for the default keychain. Each call opens it again, so
/// that the store holds no object of the system.
#[derive(Debug)]
pub(super) struct Store(Option<CString>);

impl Store {
    pub fn open() -> Result<Self, KeyStoreError> {
        Self(None).checked()
    }

    pub fn open_file(path: &Path) -> Result<Self, KeyStoreError> {
        let path = CString::new(path.as_os_str().as_bytes()).map_err(|_| KeyStoreError::Name)?;
        Self(Some(path)).checked()
    }

    fn checked(self) -> Result<Self, KeyStoreError> {
        self.keychain()?;
        Ok(self)
    }

    /// Searching all keychains would answer "absent" when the user has none. So every call names
    /// one, and it has to exist.
    fn keychain(&self) -> Result<Owned, KeyStoreError> {
        let mut keychain = ptr::null();
        // SAFETY: the path ends with NUL, and the pointers live through the call.
        check(unsafe {
            match self.0.as_deref().map(CStr::as_ptr) {
                Some(path) => SecKeychainOpen(path, &mut keychain),
                None => SecKeychainCopyDefault(&mut keychain),
            }
        })?;
        let keychain = Owned::new(keychain);
        let mut status = 0;
        // SAFETY: a live keychain, and the pointer lives through the call.
        check(unsafe { SecKeychainGetStatus(keychain.0, &mut status) })?;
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
        let _quiet = Quiet::new()?;
        let keychain = self.keychain()?;
        let service = Owned::string(name);
        let account = Owned::string("byok");
        let list = Owned::array(&keychain);
        // SAFETY: constants of the system, which it never changes.
        let mut entries = unsafe {
            vec![
                (kSecClass, kSecClassGenericPassword),
                (kSecAttrService, service.0),
                (kSecAttrAccount, account.0),
                match scope {
                    Scope::Search => (kSecMatchSearchList, list.0),
                    Scope::Add => (kSecUseKeychain, keychain.0),
                },
            ]
        };
        entries.extend_from_slice(more);
        Ok(call(Owned::dictionary(&entries).0))
    }

    pub fn read(&self, name: &str) -> Result<Option<Vec<u8>>, KeyStoreError> {
        let mut found = ptr::null();
        // SAFETY: constants of the system, which it never changes.
        let want = unsafe { (kSecReturnData, kCFBooleanTrue) };
        let status = self.with_item(name, Scope::Search, &[want], |query| {
            // SAFETY: a live dictionary, and the pointer lives through the call.
            unsafe { SecItemCopyMatching(query, &mut found) }
        })?;
        if status == errSecItemNotFound {
            return Ok(None);
        }
        check(status)?;
        // Another program may have written an item without data, which gives a null here.
        if found.is_null() {
            return Ok(Some(Vec::new()));
        }
        let data = Owned(found);
        // SAFETY: the query asked for data, so this is a `CFData` that lives through the copy. Its
        // pointer may be null only when the length is 0.
        Ok(Some(unsafe {
            match CFDataGetLength(data.0) as usize {
                0 => Vec::new(),
                length => std::slice::from_raw_parts(CFDataGetBytePtr(data.0), length).to_vec(),
            }
        }))
    }

    pub fn write(&self, name: &str, secret: &[u8]) -> Result<(), KeyStoreError> {
        let data = Owned::data(secret);
        // SAFETY: a constant of the system, which it never changes.
        let value = unsafe { (kSecValueData, data.0) };
        let change = Owned::dictionary(&[value]);
        let status = self.with_item(name, Scope::Search, &[], |query| {
            // SAFETY: two live dictionaries.
            unsafe { SecItemUpdate(query, change.0) }
        })?;
        if status != errSecItemNotFound {
            return check(status);
        }
        check(self.with_item(name, Scope::Add, &[value], |item| {
            // SAFETY: a live dictionary, and the call may be told that no result is wanted.
            unsafe { SecItemAdd(item, ptr::null_mut()) }
        })?)
    }

    pub fn delete(&self, name: &str) -> Result<(), KeyStoreError> {
        let status = self.with_item(name, Scope::Search, &[], |query| {
            // SAFETY: a live dictionary.
            unsafe { SecItemDelete(query) }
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
