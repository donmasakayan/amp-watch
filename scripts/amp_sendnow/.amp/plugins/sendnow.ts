// Amp Watch `continue --steer` helper. Loaded only when Amp runs with this plugin directory as its cwd,
// and inert unless AMP_SENDNOW_REQ points at a request file written by amp_watch.py.
// It appends one user message to the opened thread with Amp's documented steer option
// (PluginThread.appendUserMessage(message, { steer: true }): "When steer is true and the thread is busy, the message is
// queued as a steering message and is preferred when the thread next dequeues work").
// Result phases written to req.out: "appending" (before the call) then "done" with ok true/false. Never retries.
import { readFileSync, writeFileSync } from 'node:fs'

export const description = 'Amp Watch send-now: steer one message into the opened thread (inert unless AMP_SENDNOW_REQ is set)'

export default function (amp: any) {
	const reqPath = process.env.AMP_SENDNOW_REQ
	if (!reqPath) return
	let fired = false
	// Fire once: right at load (observer/interactive view, where session.start never fires), else on session.start.
	const fire = async (event: any, ctx: any, via: string) => {
		if (fired) return
		let req: any
		try { req = JSON.parse(readFileSync(reqPath, 'utf8')) } catch { return }
		if (!req || !req.thread || !req.out) return
		if (event && event?.thread?.id !== req.thread) return
		fired = true
		const res: any = { thread: req.thread, phase: 'appending', via, at: Date.now() }
		writeFileSync(req.out, JSON.stringify(res))
		try {
			const t = ctx?.thread && ctx.thread.id === req.thread ? ctx.thread : amp.threads.get(req.thread)
			try { res.state_before = await t.state.get() } catch { res.state_before = null }
			await t.appendUserMessage({ type: 'user-message', content: String(req.text) }, { steer: true })
			res.ok = true
		} catch (e: any) {
			res.ok = false
			res.error = String((e && e.message) || e).slice(0, 300)
		}
		res.phase = 'done'
		res.done_at = Date.now()
		writeFileSync(req.out, JSON.stringify(res))
	}
	amp.on('session.start', (event: any, ctx: any) => fire(event, ctx, 'session.start'))
	setTimeout(() => { fire(null, null, 'load').catch(() => {}) }, 1500)
}
