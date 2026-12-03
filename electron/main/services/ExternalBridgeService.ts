import { Result } from '@praha/byethrow'
import { createLogger } from '#/logger'
import { accountManager } from '#/managers/AccountManager'
import { WebSocketService } from './WebSocketService'

/**
 * 给外部应用（轻松播）用的本地通用接口。
 *
 * 端口从 OBA_BRIDGE_PORT 读，默认 12354，只监听 127.0.0.1。
 * - 评论/进场/订单事件：由 CommentListenerTask 调 broadcast() 推出去
 * - 指令：status / startListener / sendComment / popup / ping
 *   / startTask / stopTask / updateTaskConfig / listTasks
 */
class ExternalBridgeService {
  private ws = new WebSocketService()
  private logger = createLogger('外部桥')
  private started = false
  private port = Number.parseInt(process.env.OBA_BRIDGE_PORT || '12354', 10)

  async start() {
    if (this.started) return
    try {
      await this.ws.start(this.port, data => this.onMessage(data))
      this.started = true
      this.logger.success(`外部接口已启动：ws://127.0.0.1:${this.port}`)
    } catch (err) {
      this.logger.error('外部接口启动失败', err)
    }
  }

  stop() {
    this.ws.stop()
    this.started = false
  }

  broadcast(comment: unknown) {
    this.ws.broadcast(comment)
  }

  getPlatform(accountId: string): string {
    const found = accountManager.getSession(accountId)
    return Result.isSuccess(found) ? found.value.getPlatformName() : ''
  }

  private async onMessage(data: any) {
    const id = data?.id
    const action = String(data?.action || '')
    const ack = (ok: boolean, extra: Record<string, unknown> = {}) =>
      this.ws.reply({ type: 'ack', id, ok, action, ...extra })

    try {
      if (action === 'ping') {
        ack(true, { pong: true })
        return
      }
      if (action === 'status') {
        const accounts = Array.from(accountManager.accountSessions.keys()).map(key => {
          const found = accountManager.getSession(key)
          return {
            id: key,
            name: accountManager.getAccountName(key),
            platform: Result.isSuccess(found) ? found.value.getPlatformName() : '',
            status: Result.isSuccess(found) ? found.value.getStatus() : null,
          }
        })
        ack(true, {
          accounts,
          accountId: String(data?.accountId || ''),
          bridge: this.started,
          port: this.port,
        })
        return
      }

      const targetId = String(data?.accountId || '')
      const session = accountManager.getSession(targetId)
      if (Result.isFailure(session)) {
        ack(false, { detail: '账号未连接中控台' })
        return
      }

      if (action === 'startListener') {
        if (session.value.getStatus().activeTasks.includes('comment-listener')) {
          ack(true, { alreadyRunning: true })
          return
        }
        const started = await session.value.startTask({
          type: 'comment-listener',
          config: {
            source: data?.source || 'control',
            ws: { port: this.port },
          },
        })
        ack(
          Result.isSuccess(started),
          Result.isFailure(started)
            ? { detail: String(started.error?.message || started.error) }
            : {},
        )
        return
      }
      if (action === 'sendComment') {
        const result = await session.value.sendCommentOnce(String(data?.text || ''))
        ack(
          Result.isSuccess(result),
          Result.isFailure(result) ? { detail: String(result.error?.message || result.error) } : {},
        )
        return
      }
      if (action === 'popup') {
        const result = await session.value.popupOnce(Number(data?.number || 0))
        ack(
          Result.isSuccess(result),
          Result.isFailure(result) ? { detail: String(result.error?.message || result.error) } : {},
        )
        return
      }
      if (action === 'listTasks') {
        ack(true, { activeTasks: session.value.getStatus().activeTasks })
        return
      }
      if (action === 'startTask') {
        const rawTask = data?.task
        if (!rawTask || typeof rawTask !== 'object') {
          ack(false, { detail: '缺少 task 对象' })
          return
        }
        const task = { ...rawTask } as LiveControlTask
        // 评论监听要带上外部桥端口，事件才会广播到 127.0.0.1:12354
        if (task.type === 'comment-listener') {
          task.config = { ...(task.config || {}), ws: { port: this.port } } as CommentListenerConfig
        }
        const started = await session.value.startTask(task)
        ack(
          Result.isSuccess(started),
          Result.isFailure(started)
            ? { detail: String(started.error?.message || started.error) }
            : { activeTasks: session.value.getStatus().activeTasks },
        )
        return
      }
      if (action === 'stopTask') {
        const taskType = String(data?.taskType || '')
        if (!taskType) {
          ack(false, { detail: '缺少 taskType' })
          return
        }
        session.value.stopTask(taskType as LiveControlTask['type'])
        ack(true, { activeTasks: session.value.getStatus().activeTasks })
        return
      }
      if (action === 'updateTaskConfig') {
        const taskType = String(data?.type || '')
        if (!taskType) {
          ack(false, { detail: '缺少 type' })
          return
        }
        const result = session.value.updateTaskConfig(
          taskType as LiveControlTask['type'],
          (data?.config || {}) as never,
        )
        ack(
          Result.isSuccess(result),
          Result.isFailure(result)
            ? { detail: String(result.error?.message || result.error) }
            : { activeTasks: session.value.getStatus().activeTasks },
        )
        return
      }
      ack(false, { detail: `未知指令：${action}` })
    } catch (err) {
      this.logger.error('处理外部指令失败', err)
      ack(false, { detail: String(err) })
    }
  }
}

export const externalBridge = new ExternalBridgeService()
