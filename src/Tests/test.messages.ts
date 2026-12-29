import { WAMessageContent } from '../Types'
import { convertlidDevice, normalizeMessageContent } from '../Utils'

describe('Messages Tests', () => {
	it('maps phone-number devices to LIDs without remapping existing LIDs', () => {
		const me = '111@s.whatsapp.net'
		const meLid = '222@lid'
		const recipientLid = '444@lid'

		expect(convertlidDevice('333:7@s.whatsapp.net', recipientLid, me, meLid)).toBe('444:7@lid')
		expect(convertlidDevice('111:3@s.whatsapp.net', recipientLid, me, meLid)).toBe('222:3@lid')
		expect(convertlidDevice('222:3@lid', recipientLid, me, meLid)).toBe('222:3@lid')
		expect(convertlidDevice('333@s.whatsapp.net', undefined, me, meLid)).toBe('333@s.whatsapp.net')
		expect(convertlidDevice('111@s.whatsapp.net', recipientLid, me, undefined)).toBe('111@s.whatsapp.net')
	})

	it('should correctly unwrap messages', () => {
		const CONTENT = { imageMessage: {} }
		expectRightContent(CONTENT)
		expectRightContent({
			ephemeralMessage: { message: CONTENT }
		})
		expectRightContent({
			viewOnceMessage: {
				message: {
					ephemeralMessage: { message: CONTENT }
				}
			}
		})
		expectRightContent({
			viewOnceMessage: {
				message: {
					viewOnceMessageV2: {
						message: {
							ephemeralMessage: { message: CONTENT }
						}
					}
				}
			}
		})

		function expectRightContent(content: WAMessageContent) {
			expect(normalizeMessageContent(content)).toHaveProperty('imageMessage')
		}
	})
})
