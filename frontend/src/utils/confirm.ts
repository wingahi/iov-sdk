import { ElMessageBox } from 'element-plus'

/**
 * 危险操作二次确认，必须填写原因（《05》§1.16：危险操作二次确认并填原因）。
 * 用户取消时抛出异常，调用方自行忽略。
 */
export async function requireReason(title: string, message?: string): Promise<string> {
  const result = await ElMessageBox.prompt(message ?? '', title, {
    confirmButtonText: '确认',
    cancelButtonText: '取消',
    inputPlaceholder: '请输入操作原因',
    inputValidator: (value: string) => (value && value.trim().length > 0 ? true : '必须填写操作原因'),
    type: 'warning',
    distinguishCancelAndClose: true,
  })
  return result.value.trim()
}
