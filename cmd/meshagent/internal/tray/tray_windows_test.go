package tray

import (
	"os"
	"runtime"
	"testing"
	"unsafe"

	"golang.org/x/sys/windows"
)

func TestWindowsNotificationArea(t *testing.T) {
	if os.Getenv("MESH_TRAY_TEST") != "1" {
		t.Skip("requires interactive Windows desktop")
	}
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	hwnd, err := trayWindow()
	if err != nil {
		t.Fatal(err)
	}
	defer destroyWindow.Call(hwnd)
	icon, err := createIcon(0x14a36d)
	if err != nil {
		t.Fatal(err)
	}
	defer destroyIcon.Call(icon)
	data := notifyIconData{window: hwnd, id: 1, flags: nifIcon | nifTip, icon: icon}
	data.size = uint32(unsafe.Sizeof(data))
	copy(data.tip[:], windows.StringToUTF16("Machine Mesh · 托盘测试"))
	if !data.send(nimAdd) {
		t.Fatal("NIM_ADD failed")
	}
	if !data.send(nimModify) {
		t.Error("NIM_MODIFY failed")
	}
	if !data.send(nimDelete) {
		t.Error("NIM_DELETE failed")
	}
}

func TestNativeTrayResources(t *testing.T) {
	var data notifyIconData
	want := uintptr(956)
	if unsafe.Sizeof(uintptr(0)) == 8 {
		want = 976
	}
	if unsafe.Sizeof(data) != want {
		t.Fatalf("NOTIFYICONDATAW size %d", unsafe.Sizeof(data))
	}
	icon, err := createIcon(0x14A36D)
	if err != nil {
		t.Fatal(err)
	}
	if ok, _, err := destroyIcon.Call(icon); ok == 0 {
		t.Fatal(err)
	}
}
