import { readFileSync } from 'fs'
import { createServer, Server } from 'http'
import { AddressInfo } from 'net'
import { gzipSync } from 'zlib'
import { getUrlInfo } from '../Utils/link-preview'

describe('Link previews', () => {
	let server: Server
	let baseUrl: string
	let closed: Promise<void>

	beforeAll(async () => {
		server = createServer((req, res) => {
			const path = req.url
			if (path === '/redirect') {
				res.writeHead(302, { location: '/html' }).end()
			} else if (path === '/html') {
				res.writeHead(200, { 'content-type': 'Text/HTML; charset=utf-8' })
				res.end(`<html><head><title>${req.headers['x-test'] || 'Preview'}</title></head></html>`)
			} else if (path === '/binary' || path === '/missing-type' || path === '/length' || path === '/slow') {
				closed = new Promise(resolve => res.on('close', resolve))
				if (path === '/binary') {
					res.setHeader('content-type', 'application/octet-stream')
				} else if (path !== '/missing-type') {
					res.setHeader('content-type', 'text/html')
				}
				if (path === '/length') {
					res.setHeader('content-length', 2 * 1024 * 1024 + 1)
				}
				res.flushHeaders()
			} else if (path === '/chunked') {
				res.writeHead(200, { 'content-type': 'text/html' })
				res.write(Buffer.alloc(2 * 1024 * 1024))
				res.end('x')
			} else if (path === '/gzip') {
				const body = gzipSync(Buffer.alloc(2 * 1024 * 1024 + 1))
				res.writeHead(200, {
					'content-type': 'text/html',
					'content-encoding': 'gzip',
					'content-length': body.length
				})
				res.end(body)
			} else if (path === '/boundary') {
				const body = Buffer.alloc(2 * 1024 * 1024, ' ')
				body.write('<title>Boundary</title>')
				res.writeHead(200, { 'content-type': 'text/html', 'content-length': body.length })
				res.end(body)
			} else if (path === '/image-page' || path === '/small-image-page' || path === '/gzip-image-page') {
				const imagePath =
					path === '/image-page' ? '/image' : path === '/small-image-page' ? '/small-image' : '/gzip-image'
				res.writeHead(200, { 'content-type': 'text/html' })
				res.end(`<title>Image</title><meta property="og:image" content="${baseUrl}${imagePath}">`)
			} else if (path === '/image') {
				res.writeHead(200, { 'content-type': 'image/jpeg' })
				res.write(Buffer.alloc(5 * 1024 * 1024))
				res.end('x')
			} else if (path === '/small-image') {
				res.writeHead(200, { 'content-type': 'image/jpeg' })
				res.end(readFileSync('./Media/cat.jpeg'))
			} else if (path === '/gzip-image') {
				const body = gzipSync(Buffer.alloc(5 * 1024 * 1024 + 1))
				res.writeHead(200, { 'content-type': 'image/jpeg', 'content-encoding': 'gzip', 'content-length': body.length })
				res.end(body)
			} else {
				res.writeHead(404).end()
			}
		})
		await new Promise<void>(resolve => server.listen(0, '127.0.0.1', resolve))
		baseUrl = `http://127.0.0.1:${(server.address() as AddressInfo).port}`
	})

	afterAll(async () => {
		await new Promise<void>((resolve, reject) => server.close(err => (err ? reject(err) : resolve())))
	})

	it('parses HTML after redirects and forwards configured headers', async () => {
		const info = await getUrlInfo(`${baseUrl}/redirect`, {
			thumbnailWidth: 192,
			fetchOpts: { timeout: 3000, headers: { 'x-test': 'Forwarded' } }
		})
		expect(info).toMatchObject({
			title: 'Forwarded',
			'canonical-url': `${baseUrl}/html`,
			'matched-text': `${baseUrl}/redirect`
		})
	})

	it.each(['/binary', '/missing-type'])('rejects %s without downloading its body', async path => {
		await expect(getUrlInfo(baseUrl + path)).resolves.toBeUndefined()
		await closed
	})

	it('rejects oversized content-length before reading the body', async () => {
		await expect(getUrlInfo(`${baseUrl}/length`)).rejects.toThrow('exceeds 2097152 bytes')
		await closed
	})

	it.each(['/chunked', '/gzip'])('limits decoded %s bodies', async path => {
		await expect(getUrlInfo(baseUrl + path)).rejects.toThrow('exceeds 2097152 bytes')
	})

	it('accepts HTML at the size limit', async () => {
		await expect(getUrlInfo(`${baseUrl}/boundary`)).resolves.toMatchObject({ title: 'Boundary' })
	})

	it('times out while reading the body', async () => {
		await expect(getUrlInfo(`${baseUrl}/slow`, { thumbnailWidth: 192, fetchOpts: { timeout: 100 } })).rejects.toThrow()
		await closed
	})

	it.each(['/image-page', '/gzip-image-page'])('limits %s thumbnails before uploading', async path => {
		const uploadImage = jest.fn(async () => ({ mediaUrl: '', directPath: '' }))
		await expect(
			getUrlInfo(baseUrl + path, { thumbnailWidth: 192, fetchOpts: { timeout: 3000 }, uploadImage })
		).rejects.toThrow('thumbnail exceeds 5242880 bytes')
		expect(uploadImage).not.toHaveBeenCalled()
	})

	it('generates thumbnails for images within the limit', async () => {
		const info = await getUrlInfo(`${baseUrl}/small-image-page`)
		expect(info?.title).toBe('Image')
		expect(info?.jpegThumbnail?.length).toBeGreaterThan(0)
	})
})
