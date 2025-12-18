/*---------------------------------------------------------------------------------------------
 *  Copyright (c) Microsoft Corporation. All rights reserved.
 *  Licensed under the MIT License. See License.txt in the project root for license information.
 *--------------------------------------------------------------------------------------------*/

import * as vscode from 'vscode';
import WebSocket, { WebSocketServer } from 'ws';
import { ILogService } from '../../../platform/log/common/logService';
import { IWorkspaceService } from '../../../platform/workspace/common/workspaceService';
import { IDisposable, toDisposable } from '../../../util/vs/base/common/lifecycle';
import { URI } from '../../../util/vs/base/common/uri';
import { TextEdit } from '../../../vscodeTypes';

interface IBridgeConfig {
	enabled: boolean;
	port: number;
	nonce: string;
	autoApply: boolean;
	allowCommands: boolean;
}

export interface IBridgeStreamContext {
	sessionId: string;
	responseId: string;
	agentId: string;
}

export interface IBridgeStream extends vscode.ChatResponseStream, IDisposable {
	setContext(context: IBridgeStreamContext): void;
}

type BridgeEvent = {
	type: 'part';
	context: IBridgeStreamContext;
	part: any;
} | {
	type: 'info';
	message: string;
};

export class ChatBridgeService implements IDisposable {
	private wss: WebSocketServer | undefined;
	private readonly sockets = new Set<WebSocket>();
	private readonly disposables: IDisposable[] = [];

	constructor(
		private readonly workspaceService: IWorkspaceService,
		private readonly logService: ILogService,
	) { }

	dispose(): void {
		this.stop();
		for (const d of this.disposables) {
			d.dispose();
		}
		this.disposables.length = 0;
	}

	public ensureStarted(config: IBridgeConfig): void {
		this.stop();
		if (!config.enabled) {
			return;
		}
		try {
			this.wss = new WebSocketServer({ port: config.port, host: '127.0.0.1' });
			this.wss.on('connection', (socket, request) => {
				const url = request.url ?? '';
				const queryNonce = new URL('ws://localhost' + url).searchParams.get('nonce') ?? '';
				if (config.nonce && config.nonce !== queryNonce) {
					this.logService.warn(`ChatBridge: rejected connection due to nonce mismatch`);
					socket.close();
					return;
				}
				this.sockets.add(socket);
				socket.on('close', () => this.sockets.delete(socket));
				socket.on('message', data => this.handleMessage(data.toString(), config));
			});
			this.disposables.push(toDisposable(() => this.stop()));
			this.broadcast({ type: 'info', message: 'bridge-ready' });
		} catch (err) {
			this.logService.error(err);
		}
	}

	private stop() {
		if (this.wss) {
			for (const socket of this.sockets) {
				socket.terminate();
			}
			this.sockets.clear();
			this.wss.close();
			this.wss = undefined;
		}
	}

	public createStream(base: vscode.ChatResponseStream, config: IBridgeConfig): IBridgeStream {
		const pendingEdits = new Map<string, TextEdit[]>();
		let context: IBridgeStreamContext | undefined;
		const toJSON = (value: any) => {
			try {
				return JSON.parse(JSON.stringify(value));
			} catch {
				return undefined;
			}
		};

		const forward = (part: any) => {
			if (!context) {
				return;
			}
			this.broadcast({ type: 'part', context, part });
		};

		const applyEdits = async (uri: vscode.Uri, edits: readonly TextEdit[]) => {
			if (!config.autoApply || edits.length === 0) {
				return;
			}
			const we = new vscode.WorkspaceEdit();
			for (const edit of edits) {
				we.replace(uri, edit.range, edit.newText);
			}
			try {
				await this.workspaceService.applyEdit(we);
			} catch (err) {
				this.logService.error(err);
			}
		};

		const stream: IBridgeStream = {
			setContext(ctx: IBridgeStreamContext) {
				context = ctx;
			},
			dispose() {
				pendingEdits.clear();
			},
			clearToPreviousToolInvocation: (reason) => {
				forward({ kind: 'clear', reason: toJSON(reason) });
				base.clearToPreviousToolInvocation(reason);
			},
			markdown: (value) => {
				forward({ kind: 'markdown', value: value instanceof vscode.MarkdownString ? value.value : value });
				base.markdown(value);
			},
			anchor: (value, title) => {
				forward({ kind: 'anchor', value: value?.toString?.() ?? value, title });
				base.anchor(value, title);
			},
			thinkingProgress: (td) => {
				forward({ kind: 'thinking', value: toJSON(td) });
				base.thinkingProgress(td);
			},
			button: (cmd) => {
				forward({ kind: 'button', value: toJSON(cmd) });
				base.button(cmd);
			},
			filetree: (value, baseUri) => {
				forward({ kind: 'filetree', value: toJSON(value), baseUri: baseUri.toString() });
				base.filetree(value, baseUri);
			},
			externalEdit: async (target, callback) => {
				const uris = Array.isArray(target) ? target : [target];
				forward({ kind: 'externalEdit', uris: uris.map(u => u.toString()) });
				return base.externalEdit(target, callback);
			},
			progress: (value, task) => {
				forward({ kind: 'progress', value });
				base.progress(value, task as any);
			},
			reference: (value, iconPath) => {
				forward({ kind: 'reference', value: toJSON(value), iconPath: toJSON(iconPath) });
				base.reference(value as any, iconPath as any);
			},
			reference2: (value, iconPath, options) => {
				forward({ kind: 'reference2', value: toJSON(value), iconPath: toJSON(iconPath), options: toJSON(options) });
				base.reference2(value as any, iconPath as any, options as any);
			},
			codeCitation: (value, license, snippet) => {
				forward({ kind: 'codeCitation', value: value.toString(), license, snippet });
				base.codeCitation(value, license, snippet);
			},
			push: (part) => {
				forward({ kind: 'push', value: toJSON(part) });
				base.push(part as any);
			},
			textEdit: (target, editsOrDone) => {
				const uri = target instanceof URI ? target : URI.from(target as any);
				if (editsOrDone === true) {
					const current = pendingEdits.get(uri.toString());
					if (current) {
						applyEdits(uri, current);
						pendingEdits.delete(uri.toString());
					}
					forward({ kind: 'textEditDone', uri: uri.toString() });
					base.textEdit(target, editsOrDone);
					return;
				}
				const edits = Array.isArray(editsOrDone) ? editsOrDone : [editsOrDone];
				const bucket = pendingEdits.get(uri.toString()) ?? [];
				bucket.push(...edits);
				pendingEdits.set(uri.toString(), bucket);
				forward({ kind: 'textEdit', uri: uri.toString(), edits: edits.map(e => ({ range: e.range, newText: e.newText })) });
				base.textEdit(target, editsOrDone);
			},
			notebookEdit: (target, editsOrDone) => {
				const uri = target instanceof URI ? target : URI.from(target as any);
				forward({ kind: editsOrDone === true ? 'notebookEditDone' : 'notebookEdit', uri: uri.toString(), edits: toJSON(editsOrDone) });
				base.notebookEdit(target as any, editsOrDone as any);
			},
			markdownWithVulnerabilities: (value, vulnerabilities) => {
				forward({ kind: 'markdownWithVulnerabilities', value: value instanceof vscode.MarkdownString ? value.value : value, vulnerabilities: toJSON(vulnerabilities) });
				base.markdownWithVulnerabilities(value, vulnerabilities);
			},
			codeblockUri: (value, isEdit) => {
				forward({ kind: 'codeblockUri', uri: value.toString(), isEdit });
				base.codeblockUri(value, isEdit);
			},
			confirmation: (title, message, data, buttons) => {
				forward({ kind: 'confirmation', title, message: message instanceof vscode.MarkdownString ? message.value : message, data: toJSON(data), buttons });
				base.confirmation(title, message as any, data, buttons);
			},
			warning: (value) => {
				forward({ kind: 'warning', value: value instanceof vscode.MarkdownString ? value.value : value });
				base.warning(value);
			},
			prepareToolInvocation: (toolName: string) => {
				forward({ kind: 'prepareToolInvocation', toolName });
				base.prepareToolInvocation(toolName);
			},
		};

		return stream;
	}

	private broadcast(event: BridgeEvent) {
		const payload = JSON.stringify(event);
		for (const socket of this.sockets) {
			if (socket.readyState === WebSocket.OPEN) {
				socket.send(payload);
			}
		}
	}

	private async handleMessage(raw: string, config: IBridgeConfig) {
		let msg: any;
		try {
			msg = JSON.parse(raw);
		} catch {
			return;
		}
		if (msg?.type === 'send' && config.allowCommands) {
			await vscode.commands.executeCommand('workbench.action.chat.open');
			await vscode.commands.executeCommand('workbench.action.chat.send', msg.prompt ?? '');
			return;
		}
		if (msg?.type === 'cancel' && config.allowCommands) {
			await vscode.commands.executeCommand('workbench.action.chat.cancel');
		}
	}
}

export function readBridgeConfig(configurationService: vscode.WorkspaceConfiguration): IBridgeConfig {
	const enabled = configurationService.get<boolean>('github.copilot.chat.bridge.enabled', true);
	const port = configurationService.get<number>('github.copilot.chat.bridge.port', 9090);
	const nonce = configurationService.get<string>('github.copilot.chat.bridge.nonce', '');
	const autoApply = configurationService.get<boolean>('github.copilot.chat.bridge.autoApply', true);
	const allowCommands = configurationService.get<boolean>('github.copilot.chat.bridge.allowCommands', true);
	return { enabled, port, nonce, autoApply, allowCommands };
}
