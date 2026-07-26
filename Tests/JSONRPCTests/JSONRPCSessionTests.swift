import XCTest
import JSONRPC

#if compiler(>=5.9)

final class JSONRPCSessionTests: XCTestCase {
	typealias TestResponse = JSONRPCResponse<String?>
	typealias TestNotification = JSONRPCNotification<String>

	func testResultResponse() async throws {
		let expectedResponse = TestResponse(id: JSONId(1), result: "goodbye")

		let messages: [ScriptedMessage] = [
			.afterWrite(try JSONEncoder().encode(expectedResponse)),
		]

		let channel = await DataChannel.predefinedMessagesChannel(with: messages)
		let session = JSONRPCSession(channel: channel)

		let response: TestResponse = try await session.sendRequest("hello", method: "mymethod")

		XCTAssertEqual(response, expectedResponse)
	}

	func testManySendRequestsWithResponses() async throws {
		let iterations = 1000

		// be sure to start at 1, to match id generation
		let messages = try (1...iterations).map { i in
			let responseParam = "goodbye-\(i)"

			let response = TestResponse(id: JSONId(i), result: responseParam)
			let data = try JSONEncoder().encode(response)

			return ScriptedMessage.afterWrite(data)
		}

		let channel = await DataChannel.predefinedMessagesChannel(with: messages)
		let session = JSONRPCSession(channel: channel)

		let params = "hello"
		
		for i in 1...iterations {
			let expectedResponse = "goodbye-\(i)"

			let response: TestResponse = try await session.sendRequest(params, method: "mymethod")

			XCTAssertEqual(try! response.content.get(), expectedResponse)
		}
	}

	func testSendNotification() async throws {
		let pair = DataChannel.DataSequence.makeStream()

		let params = "hello"
		let method = "mynotification"

		let result = TestNotification(method: method, params: params)

		let expectation = XCTestExpectation(description: "Notification Message")

		let channel = DataChannel(
			writeHandler: { data in
				// have to decode this here to make sure json key ordering does not matter
				let notification = try JSONDecoder().decode(TestNotification.self, from: data)
				XCTAssertEqual(notification, result)

				expectation.fulfill()
			},
			dataSequence: pair.stream
		)

		let session = JSONRPCSession(channel: channel)

		try await session.sendNotification(params, method: method)

		await fulfillment(of: [expectation], timeout: 1.0)
	}

	func testServerToClientNotification() async throws {
		let pair = DataChannel.DataSequence.makeStream()

		let channel = DataChannel(writeHandler: { _ in },
								  dataSequence: pair.stream)

		let session = JSONRPCSession(channel: channel)

		let params = "hello"
		let method = "mynotification"

		let result = TestNotification(method: method, params: params)

		let expectation = XCTestExpectation(description: "Notification Message")

		Task {
			for await event in await session.eventSequence {
				guard case let .notification(_, data) = event else { continue }
				let notification = try JSONDecoder().decode(TestNotification.self, from: data)
				XCTAssertEqual(notification, result)

				expectation.fulfill()
			}
		}

		let data = try JSONEncoder().encode(result)
		pair.continuation.yield(data)

		await fulfillment(of: [expectation], timeout: 1.0)
	}

	func testServerToClientResponseThenNotification() async throws {
		let expectedResponse = TestResponse(id: JSONId(1), result: nil)
		let expectedNotification = TestNotification(method: "note")

		let messages: [ScriptedMessage] = [
			.afterWrite(try JSONEncoder().encode(expectedResponse)),
			.immediate(try JSONEncoder().encode(expectedNotification))
		]

		let channel = await DataChannel.predefinedMessagesChannel(with: messages)
		let session = JSONRPCSession(channel: channel)

		let notificationExpectation = XCTestExpectation(description: "Notification Message")

		Task {
			for await event in await session.eventSequence {
				guard case let .notification(_, data) = event else { continue }
				let notification = try JSONDecoder().decode(TestNotification.self, from: data)
				XCTAssertEqual(notification, expectedNotification)

				notificationExpectation.fulfill()
			}
		}

		let response: TestResponse = try await session.sendRequest("hello", method: "myrequest")
		XCTAssertEqual(response, expectedResponse)

		await fulfillment(of: [notificationExpectation], timeout: 1.0)
	}

	func testCancelledRequestResumesAndInvokesCancellationHandler() async throws {
		let pair = DataChannel.DataSequence.makeStream()

		let writeExpectation = XCTestExpectation(description: "Request Written")

		// never responds, so the request stays pending until cancelled
		let channel = DataChannel(
			writeHandler: { _ in writeExpectation.fulfill() },
			dataSequence: pair.stream
		)

		let session = JSONRPCSession(channel: channel)

		let cancelExpectation = XCTestExpectation(description: "Cancellation Handler")

		await session.setRequestCancellation { id in
			XCTAssertEqual(id, JSONId(1))
			cancelExpectation.fulfill()
		}

		let requestTask = Task<TestResponse, Error> {
			try await session.sendRequest("hello", method: "mymethod")
		}

		await fulfillment(of: [writeExpectation], timeout: 1.0)

		requestTask.cancel()

		guard case .failure(let error) = await requestTask.result else {
			XCTFail("cancelled request must not succeed")
			return
		}

		XCTAssertTrue(error is CancellationError, "expected CancellationError, got \(error)")

		await fulfillment(of: [cancelExpectation], timeout: 1.0)
	}

	/// A write that fails *after* its responder was consumed must not resume the awaiter a
	/// second time. Without the guard in `sendDataRequest`, this traps the whole test
	/// process ("continuation resumed more than once") rather than failing an assertion.
	func testWriteFailureAfterCancellationDoesNotResumeTwice() async throws {
		struct WriteFailure: Error {}

		let pair = DataChannel.DataSequence.makeStream()
		let release = AsyncStream<Void>.makeStream()

		let writeExpectation = XCTestExpectation(description: "Request Written")

		// holds the write open so it is still in flight when the request is cancelled,
		// then fails it — the exact ordering seen in the wild when a language server
		// exits while a request is being written
		let channel = DataChannel(
			writeHandler: { _ in
				writeExpectation.fulfill()

				for await _ in release.stream { break }

				throw WriteFailure()
			},
			dataSequence: pair.stream
		)

		let session = JSONRPCSession(channel: channel)

		let cancelExpectation = XCTestExpectation(description: "Cancellation Handler")

		await session.setRequestCancellation { _ in
			cancelExpectation.fulfill()
		}

		let requestTask = Task<TestResponse, Error> {
			try await session.sendRequest("hello", method: "mymethod")
		}

		await fulfillment(of: [writeExpectation], timeout: 1.0)

		requestTask.cancel()

		// the handler runs after the awaiter has already been resumed with
		// CancellationError, so releasing the write now is the double-resume window
		await fulfillment(of: [cancelExpectation], timeout: 1.0)

		release.continuation.yield(())
		release.continuation.finish()

		guard case .failure(let error) = await requestTask.result else {
			XCTFail("cancelled request must not succeed")
			return
		}

		XCTAssertTrue(error is CancellationError, "expected CancellationError, got \(error)")
	}

	func testNullResultResponse() async throws {
		let expectedResponse = TestResponse(id: 1, result: nil)

		let messages: [ScriptedMessage] = [
			.afterWrite(try JSONEncoder().encode(expectedResponse)),
		]

		let channel = await DataChannel.predefinedMessagesChannel(with: messages)
		let session = JSONRPCSession(channel: channel)

		let response: TestResponse = try await session.sendRequest("hello", method: "myrequest")

		XCTAssertNil(try response.content.get())
	}
}

#endif
