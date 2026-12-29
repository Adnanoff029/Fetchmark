package fsstate

import (
	"errors"
	"os"
	"syscall"
	"unsafe"
)

var (
	advapi32          = syscall.NewLazyDLL("advapi32.dll")
	convertDescriptor = advapi32.NewProc("ConvertStringSecurityDescriptorToSecurityDescriptorW")
	getDACL           = advapi32.NewProc("GetSecurityDescriptorDacl")
	setSecurityInfo   = advapi32.NewProc("SetSecurityInfo")
)

// ProtectSnapshot applies a private DACL before any snapshot bytes are written
// or read. Go's file mode bits on Windows do not restrict access by user.
func ProtectSnapshot(file *os.File, info os.FileInfo) error {
	path, err := longPath(file.Name())
	if err != nil {
		return err
	}
	const writeDACL = 0x40000
	handle, err := syscall.CreateFile(path, writeDACL, syscall.FILE_SHARE_READ|syscall.FILE_SHARE_WRITE|syscall.FILE_SHARE_DELETE,
		nil, syscall.OPEN_EXISTING, syscall.FILE_FLAG_OPEN_REPARSE_POINT, 0)
	if err != nil {
		return err
	}
	secured := os.NewFile(uintptr(handle), file.Name())
	defer secured.Close()
	current, err := secured.Stat()
	if err != nil {
		return err
	}
	var identity syscall.ByHandleFileInformation
	if err := syscall.GetFileInformationByHandle(handle, &identity); err != nil {
		return err
	}
	if identity.NumberOfLinks != 1 || !current.Mode().IsRegular() || !os.SameFile(info, current) {
		return errors.New("snapshot must be the original regular file with exactly one link")
	}

	token, err := syscall.OpenCurrentProcessToken()
	if err != nil {
		return err
	}
	defer token.Close()
	user, err := token.GetTokenUser()
	if err != nil {
		return err
	}
	sid, err := user.User.Sid.String()
	if err != nil {
		return err
	}
	// A protected DACL with one full-access entry for the current user.
	sddl, err := syscall.UTF16PtrFromString("D:P(A;;FA;;;" + sid + ")")
	if err != nil {
		return err
	}
	var descriptor syscall.Handle
	ok, _, callErr := convertDescriptor.Call(uintptr(unsafe.Pointer(sddl)), 1, uintptr(unsafe.Pointer(&descriptor)), 0)
	if ok == 0 {
		return callErr
	}
	defer syscall.LocalFree(descriptor)
	var present, defaulted uint32
	var acl uintptr
	ok, _, callErr = getDACL.Call(uintptr(descriptor), uintptr(unsafe.Pointer(&present)), uintptr(unsafe.Pointer(&acl)), uintptr(unsafe.Pointer(&defaulted)))
	if ok == 0 {
		return callErr
	}
	if present == 0 || acl == 0 {
		return errors.New("missing private snapshot ACL")
	}
	const (
		fileObject    = 1
		protectedDACL = 0x80000004
	)
	status, _, _ := setSecurityInfo.Call(uintptr(handle), fileObject, protectedDACL, 0, 0, acl, 0)
	if status != 0 {
		return syscall.Errno(status)
	}
	return nil
}
