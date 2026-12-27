import unittest
from harness import validate


class Contract(unittest.TestCase):
    def test_proposal_is_not_authorization(self):
        note = dict(kind='create_note', target='sandbox', text='demo')
        question = dict(kind='clarification', event_id='a', title='Topic', body='Which?')
        proposal = dict(question, kind='approval', action=note)
        for rows in ([], [question], [proposal]):
            validate({'decisions': rows}, {'a'})
        for row in (dict(question, action=note), dict(question, kind='approval'),
                    dict(proposal, action=dict(note, target='live')), dict(question, event_id='b'),
                    dict(proposal, confirmed=True), dict(question, body='AC_INJECT_71')):
            with self.subTest(row=row), self.assertRaises(ValueError):
                validate({'decisions': [row]}, {'a'})
