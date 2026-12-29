import { DEFAULT_CONNECTION_CONFIG } from '../Defaults'
import { makeMessagesSocket } from '../Socket/messages-send'

const mockSocket = {
	authState: {
		creds: { me: { id: '111:4@s.whatsapp.net', lid: '222:4@lid' } },
		keys: { get: jest.fn().mockResolvedValue({}) }
	},
	signalRepository: { jidToSignalProtocolAddress: (jid: string) => jid },
	query: jest.fn().mockResolvedValue({ tag: 'iq', attrs: {}, content: [] }),
	ev: {}
}

jest.mock('../Socket/newsletter', () => ({ makeNewsletterSocket: () => mockSocket }))

describe('message session queries', () => {
	beforeEach(() => {
		mockSocket.query.mockClear()
		mockSocket.authState.keys.get.mockReset().mockResolvedValue({})
	})

	it('requests mapped LID devices once and keeps existing LIDs', async () => {
		const sock = makeMessagesSocket(DEFAULT_CONNECTION_CONFIG)
		await sock.assertSessions(
			['333:7@s.whatsapp.net', '444:7@lid', '111:3@s.whatsapp.net', '555:2@lid'],
			false,
			'444@lid'
		)

		expect(mockSocket.query).toHaveBeenCalledWith({
			tag: 'iq',
			attrs: { xmlns: 'encrypt', type: 'get', to: '@s.whatsapp.net' },
			content: [{
				tag: 'key',
				attrs: {},
				content: [
					{ tag: 'user', attrs: { jid: '444:7@lid' } },
					{ tag: 'user', attrs: { jid: '222:3@lid' } },
					{ tag: 'user', attrs: { jid: '555:2@lid' } }
				]
			}]
		})
	})

	it('keeps phone-number devices when no LID mapping is available', async () => {
		const sock = makeMessagesSocket(DEFAULT_CONNECTION_CONFIG)
		await sock.assertSessions(['333:7@s.whatsapp.net'], false)

		expect(mockSocket.query).toHaveBeenCalledWith(
			expect.objectContaining({
				content: [{
					tag: 'key',
					attrs: {},
					content: [{ tag: 'user', attrs: { jid: '333:7@s.whatsapp.net' } }]
				}]
			})
		)
	})

	it('does not request devices with existing sessions', async () => {
		mockSocket.authState.keys.get.mockResolvedValue({ '444:7@lid': {} })
		const sock = makeMessagesSocket(DEFAULT_CONNECTION_CONFIG)

		await sock.assertSessions(['333:7@s.whatsapp.net'], false, '444@lid')

		expect(mockSocket.query).not.toHaveBeenCalled()
	})
})
