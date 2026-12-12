/* Continuum M13 multiboot guest. Two bytes hold all application state in RAM. */
.intel_syntax noprefix
.code32
.section .text
.balign 4
.long 0x1badb002, 0, -0x1badb002
.global _start
_start:
    cli
    mov esp, offset stack_end
    mov byte ptr [completed], 0
    mov byte ptr [pending], 0

    /* COM1, 115200 baud, 8N1. Enable and clear FIFOs. */
    mov dx, 0x3f9
    xor al, al
    out dx, al
    mov dx, 0x3fb
    mov al, 0x80
    out dx, al
    mov dx, 0x3f8
    mov al, 1
    out dx, al
    mov dx, 0x3f9
    xor al, al
    out dx, al
    mov dx, 0x3fb
    mov al, 3
    out dx, al
    mov dx, 0x3fa
    mov al, 7
    out dx, al
    mov al, 'M'
    call serial_send
    mov al, '1'
    call serial_send
    mov al, '3'
    call serial_send

receive:
    mov dx, 0x3fd
    in al, dx
    test al, 1
    jz receive
    mov dx, 0x3f8
    in al, dx
    cmp al, 's'
    je state
    cmp al, 'a'
    je prepare
    cmp al, 'w'
    je process_pending
    cmp al, 'e'
    je replace_pending
    jmp receive

prepare:
    mov byte ptr [completed], 7
    mov byte ptr [pending], 3
    jmp state
process_pending:
    mov al, byte ptr [pending]
    add byte ptr [completed], al
    jmp clear_pending
replace_pending:
    inc byte ptr [completed]
clear_pending:
    mov byte ptr [pending], 0
state:
    mov al, byte ptr [completed]
    call serial_send
    mov al, byte ptr [pending]
    call serial_send
    jmp receive

serial_send:
    mov ah, al
    mov dx, 0x3fd
wait_tx:
    in al, dx
    test al, 0x20
    jz wait_tx
    mov dx, 0x3f8
    mov al, ah
    out dx, al
    ret

.section .bss
.balign 16
completed:
    .skip 1
pending:
    .skip 1
.balign 16
    .skip 4096
stack_end:

.section .note.GNU-stack,"",@progbits
